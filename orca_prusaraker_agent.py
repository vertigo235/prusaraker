# /// script
# requires-python = ">=3.12"
#
# [tool.orcaslicer.plugin]
# name = "PrusaRaker Printer Agent"
# description = "Connects OrcaSlicer to PrusaRaker through the full Moonraker host URL."
# author = "vertigo235"
# version = "0.3.11"
# ///
"""Python printer agent for the PrusaRaker Moonraker-compatible module."""

from __future__ import annotations

import http.client
import json
import os
import re
import shutil
import ssl
import tempfile
import time
import threading
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zipfile

import orca


SUCCESS = 0
ERR_FILE_NOT_FOUND = -14
ERR_CANCELLED = -18
ERR_UPLOAD = -4020
ERR_UNSUPPORTED = -7010
CONNECT_FAILED = -2
CONNECT_LOST = 2
# Orca's current Bambu-shaped parser uses signed 32-bit masks.
MAX_LANE_INDEX = 30
# The extension that owns queue-aware printing. Uploaded files are added to
# this extension's queue at the printer when queue_print is on/auto.
QUEUE_EXTENSION_URL_PREFIX = "/api/v1/modules/com.github.aux.prusa3d.simple-queue"
QUEUE_MODE_VALUES = ("auto", "on", "off")
QUEUE_UPLOAD_TIMEOUT_SECONDS = 24 * 60 * 60
QUEUE_POLL_SECONDS = 2


class UploadCancelled(Exception):
    pass


class StaleConnection(Exception):
    pass


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, *_args, **_kwargs):
        return None


NO_REDIRECT_OPENER = urllib.request.build_opener(NoRedirect)


class PrusaRakerAgent(orca.printer_agent.PrinterAgentBase):
    """HTTP adapter with a polling status/AMS subscription."""

    def __init__(self):
        super().__init__()
        self._lock = threading.RLock()
        self._dispatch_lock = threading.Lock()
        self._stop = threading.Event()
        self._poller = None
        self._bound_dev_id = ""
        self._generation = 0
        self._base_url = ""
        self._api_key = ""
        self._ca_file = ""
        self._server_version = "0.1.0"
        self._ready_generation = None
        self._dev_id = ""
        self._selected_machine = ""
        self._on_local_connect = None
        self._on_printer_connected = None
        self._on_local_message = None
        self._on_server_error = None

    def get_name(self):
        return "PrusaRaker Moonraker Agent"

    def get_agent_info(self):
        return orca.printer_agent.AgentInfo(
            "prusaraker",
            "PrusaRaker",
            "0.3.11",
            "Moonraker-compatible Prusa Connect printer agent",
        )

    def get_filament_sync_mode(self):
        # The agent polls lane_data and emits the normal LAN callback. The host
        # treats this as subscription mode and reloads AMS data after parsing it.
        return orca.printer_agent.FilamentSyncMode.Subscription

    def connect_printer(self, params):
        self._stop_connection(clear_binding=False)
        try:
            base_url = self._resolve_base_url(params)
        except Exception as error:
            # The preset points at the Moonraker bridge (bare host:port) or an
            # invalid URL. The agent needs the full PrusaRaker module URL.
            print(f"[prusaraker agent] connect failed: {error}", file=__import__("sys").stderr)
            return CONNECT_FAILED
        if not base_url or not params.dev_id or _normalize_dev_id(_endpoint_dev_id(base_url)) != _normalize_dev_id(params.dev_id):
            return CONNECT_FAILED

        with self._dispatch_lock:
            with self._lock:
                self._generation += 1
                generation = self._generation
                stop = threading.Event()
                self._stop = stop
                self._base_url = base_url
                self._api_key = _resolve_api_key(params.password, self._read_config())
                self._ca_file = params.ca_file or ""
                self._server_version = "0.1.0"
                self._ready_generation = None
                self._dev_id = params.dev_id
                self._selected_machine = params.dev_id
                self._poller = threading.Thread(
                    target=self._run_connection,
                    args=(generation, stop, base_url, self._api_key, self._ca_file, params.dev_id),
                    name="prusaraker-agent",
                    daemon=True,
                )
                self._poller.start()
        return SUCCESS

    def disconnect_printer(self):
        self._stop_connection(clear_binding=True)
        return SUCCESS

    def _stop_connection(self, clear_binding=False):
        with self._dispatch_lock:
            with self._lock:
                self._generation += 1
                stop = self._stop
                poller = self._poller
                self._poller = None
                self._base_url = ""
                self._api_key = ""
                self._ca_file = ""
                self._server_version = "0.1.0"
                self._ready_generation = None
                self._dev_id = ""
                if clear_binding:
                    self._bound_dev_id = ""
        stop.set()
        if poller and poller is not threading.current_thread():
            poller.join(timeout=2)

    def _run_connection(self, generation, stop, base_url, api_key, ca_file, dev_id):
        try:
            info = self._json_request("GET", "/server/info", base_url, api_key, ca_file)
            state = str(info.get("result", {}).get("klippy_state", "")).lower()
            if state != "ready":
                raise RuntimeError(f"printer is not ready: {state}")
            if not self._is_current(generation, dev_id):
                return
            with self._lock:
                if not self._is_current_locked(generation, dev_id):
                    return
                self._server_version = str(info.get("result", {}).get("moonraker_version", "0.1.0"))
            self._emit_version(info, generation, dev_id)
            self._emit_status(generation, base_url, api_key, ca_file, dev_id)
            with self._lock:
                if not self._is_current_locked(generation, dev_id):
                    return
                self._ready_generation = generation
            self._emit_connect(0, dev_id, "0", generation)
            with self._lock:
                connected = self._on_printer_connected if self._is_current_locked(generation, dev_id) else None
            if connected:
                connected(dev_id)
        except Exception as error:
            self._report_error(generation, base_url, dev_id, str(error), failed=True)
            return

        while not stop.wait(5):
            if not self._is_current(generation, dev_id):
                return
            try:
                self._emit_status(generation, base_url, api_key, ca_file, dev_id)
            except Exception as error:
                self._report_error(generation, base_url, dev_id, str(error), failed=False)

    def start_discovery(self, start, sending):
        # Preset-backed connections supply the URL. Discovery is intentionally
        # passive; this agent does not scan the local network.
        return True

    def bind_detect(self, dev_ip, sec_link, detect):
        # Orca stores dev_id as the machine identity (host:port), while the full
        # URL is retained for resolution. Both come from dev_ip.
        detect.dev_id = _endpoint_dev_id(dev_ip) if _has_scheme(dev_ip) else _normalize_dev_id(dev_ip)
        detect.dev_name = dev_ip
        detect.connect_type = "lan"
        detect.bind_state = "free"
        with self._lock:
            self._bound_dev_id = dev_ip
        return SUCCESS

    def get_user_selected_machine(self):
        with self._lock:
            return self._selected_machine

    def set_user_selected_machine(self, dev_id):
        with self._lock:
            self._selected_machine = dev_id
        return SUCCESS

    def send_message(self, dev_id, json_str, qos, flag):
        return self.send_message_to_printer(dev_id, json_str, qos, flag)

    def send_message_to_printer(self, dev_id, json_str, qos, flag):
        try:
            message = json.loads(json_str)
        except (TypeError, ValueError):
            return ERR_UNSUPPORTED

        try:
            generation, target, base_url, api_key, ca_file = self._connection_snapshot(dev_id)
        except Exception:
            return CONNECT_FAILED

        if message.get("info", {}).get("command") == "get_version":
            threading.Thread(target=self._emit_version_async, args=(generation, dev_id), daemon=True).start()
            return SUCCESS

        command = message.get("print", {}).get("command")
        pushing_command = message.get("pushing", {}).get("command")
        if command == "pushall" or pushing_command == "pushall":
            threading.Thread(target=self._emit_status_async, args=(generation, base_url, api_key, ca_file, dev_id), daemon=True).start()
            return SUCCESS

        scripts = {
            "pause": "PAUSE",
            "resume": "RESUME",
            "stop": "CANCEL_PRINT",
            "gcode_line": message.get("print", {}).get("param", ""),
        }
        script = scripts.get(command)
        if script is None:
            return ERR_UNSUPPORTED
        threading.Thread(
            target=self._run_script,
            args=(generation, base_url, api_key, ca_file, dev_id, script),
            daemon=True,
        ).start()
        return SUCCESS

    def start_local_print(self, params, update_fn, cancel_fn):
        return self._upload_print(params, update_fn, cancel_fn, True)

    def start_send_gcode_to_sdcard(self, params, update_fn, cancel_fn, wait_fn):
        return self._upload_print(params, update_fn, cancel_fn, False)

    def start_local_print_with_record(self, params, update_fn, cancel_fn, wait_fn):
        return self._upload_print(params, update_fn, cancel_fn, True)

    def start_print(self, params, update_fn, cancel_fn, wait_fn):
        return self._upload_print(params, update_fn, cancel_fn, True)

    def start_sdcard_print(self, params, update_fn, cancel_fn):
        remote = getattr(params, "dst_file", "")
        filename = _safe_remote_name(remote)
        if not filename:
            return ERR_FILE_NOT_FOUND
        if cancel_fn and cancel_fn():
            return ERR_CANCELLED
        request_started = False
        try:
            initial_generation, _initial_dev_id, _initial_base, _initial_key, _initial_ca = self._connection_snapshot(getattr(params, "dev_id", "") or None)
            with self._dispatch_lock:
                generation, dev_id, base_url, api_key, ca_file = self._connection_snapshot(getattr(params, "dev_id", "") or None)
                cancelled = bool(cancel_fn and cancel_fn())
                if generation != initial_generation or cancelled:
                    return ERR_CANCELLED if cancelled else CONNECT_FAILED
                request_started = True
                self._json_request("POST", "/printer/print/start", base_url, api_key, ca_file, {"filename": filename})
            if update_fn:
                update_fn(6, 100, "Print queued")
            return SUCCESS
        except Exception as error:
            if not request_started and cancel_fn and cancel_fn():
                return ERR_CANCELLED
            if not request_started:
                return CONNECT_FAILED
            self._report_error(generation if "generation" in locals() else self._generation, base_url if "base_url" in locals() else "", dev_id if "dev_id" in locals() else "", str(error), failed=False)
            return ERR_UPLOAD

    def get_camera_stream_mode(self):
        return orca.printer_agent.CameraStreamMode.None_

    def get_camera_url(self):
        return ""

    def fetch_filament_info(self, dev_id, sync_mode=orca.printer_agent.FilamentSyncMode.Pull):
        # Subscription mode is used because the host's pull callback returns
        # only bool; the normal local-message callback carries AMS data into
        # MachineObject and triggers the sidebar refresh.
        try:
            generation, target, base_url, api_key, ca_file = self._connection_snapshot(dev_id)
            threading.Thread(target=self._emit_status_async, args=(generation, base_url, api_key, ca_file, target), daemon=True).start()
            return True
        except Exception as error:
            return False

    def set_on_ssdp_msg_fn(self, callback):
        return SUCCESS

    def set_on_printer_connected_fn(self, callback):
        self._on_printer_connected = callback
        return SUCCESS

    def set_on_subscribe_failure_fn(self, callback):
        return SUCCESS

    def set_on_message_fn(self, callback):
        return SUCCESS

    def set_on_user_message_fn(self, callback):
        return SUCCESS

    def set_on_local_connect_fn(self, callback):
        self._on_local_connect = callback
        return SUCCESS

    def set_on_local_message_fn(self, callback):
        self._on_local_message = callback
        return SUCCESS

    def set_queue_on_main_fn(self, callback):
        return SUCCESS

    def set_server_callback(self, callback):
        self._on_server_error = callback
        return SUCCESS

    def _bound_base_url(self, params, dev_id):
        """Returns the URL for a device bound through the bind flow.

        Accepts a bare host[:port] or a full URL. Binding through the Moonraker
        bridge proxy (bare host:port) uses the proxy's path rewriting.
        """
        with self._lock:
            bound = self._bound_dev_id
        if not bound:
            return ""
        if _has_scheme(bound):
            url = _validate_base_url(bound)
            parsed = urllib.parse.urlsplit(url)
            host = parsed.hostname or ""
            port = parsed.port
            dev_bound = host if port is None else f"{host}:{port}"
            if dev_id and _normalize_dev_id(dev_bound) != _normalize_dev_id(dev_id):
                return ""
            return url
        if dev_id and _normalize_dev_id(bound) != _normalize_dev_id(dev_id):
            return ""
        scheme = "https" if params.use_ssl else "http"
        return _validate_base_url(f"{scheme}://{bound}")

    def _resolve_base_url(self, params):
        bound = self._bound_base_url(params, params.dev_id)
        if bound:
            return bound

        config = self._read_config()
        configured = config.get("base_url", "")
        if configured:
            return _validate_base_url(configured)

        print_host = ""
        preset_port = ""
        try:
            preset = orca.host.preset_bundle().current_printer_preset()
            print_host = preset.config_value("print_host") or ""
            preset_port = preset.config_value("printhost_port") or ""
        except Exception:
            pass
        if print_host:
            if not _has_scheme(print_host):
                scheme = "https" if params.use_ssl else "http"
                print_host = f"{scheme}://{print_host}"
            validated = _validate_base_url(print_host)
            parsed = urllib.parse.urlsplit(validated)
            effective_port = preset_port or params.port
            if effective_port:
                host = parsed.hostname or ""
                if ":" in host and not host.startswith("["):
                    host = "[" + host + "]"
                print_host = urllib.parse.urlunsplit((parsed.scheme, host + ":" + str(effective_port), parsed.path, "", ""))
                return _validate_base_url(print_host)
            return validated

        scheme = "https" if params.use_ssl else "http"
        host = params.host
        if not host:
            return ""
        port = (":" + params.port) if params.port else ""
        return _validate_base_url(f"{scheme}://{host}{port}")

    def _read_config(self):
        try:
            value = json.loads(self.get_config())
            return value if isinstance(value, dict) else {}
        except Exception:
            return {}

    def _queue_print_mode(self):
        mode = str(self._read_config().get("queue_print", "auto") or "auto").strip().lower()
        return mode if mode in QUEUE_MODE_VALUES else "auto"

    def _queue_target(self):
        """Returns (connect_base_url, printer_id) for the queue handoff.

        Raises ValueError when the configuration is unusable.
        """
        config = self._read_config()
        connect_base = config.get("connect_base_url", "")
        if not isinstance(connect_base, str) or not connect_base.strip():
            raise ValueError("queue printing requires connect_base_url (the Prusa Connect base URL)")
        try:
            validated = _validate_base_url(connect_base.strip())
        except Exception as error:
            raise ValueError("connect_base_url is not a valid HTTP(S) URL: " + str(error)) from error
        printer_id = config.get("queue_printer_id", "")
        printer_id_value = printer_id.strip() if isinstance(printer_id, str) else ""
        if not isinstance(printer_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", printer_id_value) or ".." in printer_id_value:
            raise ValueError("queue printing requires a valid queue_printer_id (the printer GUID as Prusa Connect names it)")
        return validated, printer_id_value

    def _queue_available(self, connect_base, printer_id, api_key, ca_file, cancel_fn=None):
        """Probes whether the queue extension is installed and reachable."""
        if cancel_fn and cancel_fn():
            raise UploadCancelled()
        try:
            self._json_request("GET", QUEUE_EXTENSION_URL_PREFIX + "/queues/summary", connect_base, api_key, ca_file)
        except Exception:
            if cancel_fn and cancel_fn():
                raise UploadCancelled()
            return False
        if cancel_fn and cancel_fn():
            raise UploadCancelled()
        return True

    def _add_to_queue(self, connect_base, printer_id, api_key, ca_file, filename, cancel_fn=None):
        """Adds the landed file on the printer to the queue extension."""
        if cancel_fn and cancel_fn():
            raise UploadCancelled()
        route = f"{QUEUE_EXTENSION_URL_PREFIX}/printers/{urllib.parse.quote(printer_id, safe='')}/entries"
        self._json_request("POST", route, connect_base, api_key, ca_file, {"path": "usb/" + filename})

    def _wait_for_upload(self, base_url, api_key, ca_file, queue_id, cancel_fn=None, guard_fn=None, update_fn=None, sleep_fn=time.sleep):
        """Waits until PrusaRaker has landed or rejected the upload."""
        deadline = time.monotonic() + QUEUE_UPLOAD_TIMEOUT_SECONDS
        while True:
            if cancel_fn and cancel_fn():
                raise UploadCancelled()
            if guard_fn and not guard_fn():
                raise StaleConnection()
            response = self._json_request("GET", "/server/files/queue", base_url, api_key, ca_file)
            result = response.get("result", {}) if isinstance(response, dict) else {}
            jobs = result.get("jobs", []) if isinstance(result, dict) else []
            job = next((item for item in jobs if item.get("queue_id") == queue_id), None)
            if job is None:
                if result.get("recovery_required") or result.get("blocked"):
                    raise RuntimeError("upload queue became blocked before the file was confirmed on the printer")
                return
            if job.get("status") == "failed":
                raise RuntimeError("upload failed: " + str(job.get("error") or "the printer rejected the file"))
            if update_fn:
                update_fn(1, 0, "Uploading to printer...")
            if time.monotonic() >= deadline:
                raise RuntimeError("timed out waiting for the file to reach the printer")
            sleep_fn(QUEUE_POLL_SECONDS)

    def _upload_and_queue(self, params, source, name, generation, dev_id, base_url, api_key, ca_file, cancel_fn, guard, update_fn, mode):
        try:
            connect_base, printer_id = self._queue_target()
        except Exception as error:
            if mode == "on":
                raise RuntimeError(str(error)) from error
            return None  # auto mode: caller falls back to direct printing
        if not self._queue_available(connect_base, printer_id, api_key, ca_file, cancel_fn):
            if mode == "on":
                raise RuntimeError("the queue extension is not available at " + connect_base + "; set queue_print=off to disable queueing")
            return None  # auto mode: caller falls back to direct printing
        extension = ".bgcode" if str(name).lower().endswith(".bgcode") else ".gcode"
        filename = _safe_upload_name(name, extension) or ("print" + extension)
        response = self._upload_multipart(source, name, False, cancel_fn, guard, base_url, api_key, ca_file)
        queue_id = response.get("queue_id") if isinstance(response, dict) else None
        if not queue_id:
            raise RuntimeError("upload was accepted without a queue ID; it cannot be handed to the print queue safely")
        self._wait_for_upload(base_url, api_key, ca_file, queue_id, cancel_fn, guard, update_fn)
        try:
            self._add_to_queue(connect_base, printer_id, api_key, ca_file, filename, cancel_fn)
        except Exception as error:
            raise RuntimeError("file reached the printer but could not be added to the queue: " + str(error)) from error
        return response

    def _url(self, base_url, route):
        if not base_url:
            raise RuntimeError("PrusaRaker is not connected")
        return base_url + (route if route.startswith("/") else "/" + route)

    def _headers(self, api_key):
        headers = {"Accept": "application/json"}
        if api_key:
            headers["X-Api-Key"] = api_key
        return headers

    def _ssl_context(self, ca_file):
        if not ca_file:
            return None
        return ssl.create_default_context(cafile=ca_file)

    def _json_request(self, method, route, base_url, api_key, ca_file, body=None):
        data = None
        headers = self._headers(api_key)
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(self._url(base_url, route), data=data, headers=headers, method=method)
        try:
            context = self._ssl_context(ca_file) if urllib.parse.urlsplit(base_url).scheme == "https" else None
            opener = NO_REDIRECT_OPENER
            if context is not None:
                opener = urllib.request.build_opener(NoRedirect, urllib.request.HTTPSHandler(context=context))
            with opener.open(request, timeout=10) as response:
                payload = response.read()
        except urllib.error.HTTPError as error:
            raise RuntimeError(f"HTTP {error.code} from PrusaRaker") from error
        except urllib.error.URLError as error:
            raise RuntimeError(f"PrusaRaker connection failed: {error.reason}") from error
        return json.loads(payload.decode("utf-8")) if payload else {}

    def _emit_version_async(self, generation, dev_id):
        try:
            current_generation, target, _base, _key, _ca = self._connection_snapshot(dev_id)
            if current_generation == generation:
                self._emit_version({}, generation, target)
        except Exception:
            return

    def _emit_status_async(self, generation, base_url, api_key, ca_file, dev_id):
        try:
            current_generation, target, current_base, current_key, current_ca = self._connection_snapshot(dev_id)
            if current_generation != generation:
                return
            self._emit_status(current_generation, current_base, current_key, current_ca, target)
        except Exception as error:
            self._report_error(generation, base_url, dev_id, str(error), failed=False)

    def _run_script(self, generation, base_url, api_key, ca_file, dev_id, script):
        try:
            with self._dispatch_lock:
                current_generation, target, current_base, current_key, current_ca = self._connection_snapshot(dev_id)
                if current_generation != generation:
                    return
                self._json_request("POST", "/printer/gcode/script", current_base, current_key, current_ca, {"script": script})
        except Exception as error:
            self._report_error(generation, base_url, dev_id, str(error), failed=False)

    def _emit_status(self, generation, base_url, api_key, ca_file, dev_id):
        response = self._json_request(
            "GET",
            "/printer/objects/query?print_stats&virtual_sdcard&extruder&heater_bed&fan&toolhead",
            base_url,
            api_key,
            ca_file,
        )
        status = response.get("result", {}).get("status", {})
        payload = self._status_payload(status)
        try:
            lane_response = self._json_request("GET", "/server/database/item?namespace=lane_data", base_url, api_key, ca_file)
            payload["ams"] = self._lane_payload(lane_response)
        except Exception:
            # Status remains useful when a printer has no feeder or lane_data
            # is temporarily unavailable; an empty AMS envelope clears stale trays.
            payload["ams"] = {"ams": [], "ams_exist_bits": "0", "tray_exist_bits": "0"}
        self._emit_message({"print": payload}, dev_id, generation)

    def _status_payload(self, status):
        print_stats = status.get("print_stats", {})
        state = str(print_stats.get("state", "standby")).lower()
        state_map = {"printing": "RUNNING", "paused": "PAUSE", "complete": "FINISH", "error": "FAILED", "cancelled": "FAILED"}
        stage_map = {"printing": 1, "paused": 2, "complete": 3, "error": 4, "cancelled": 4}
        payload = {
            "command": "push_status",
            "msg": 0,
            "support_mqtt_alive": True,
            "gcode_state": state_map.get(state, "IDLE"),
            "mc_print_stage": stage_map.get(state, 0),
            "mc_print_error_code": 0,
            "print_error": 0,
            "sdcard": True,
            "home_flag": 256,
            "nozzle_temp_range": [100, 370],
            "bed_temp_range": [0, 120],
            "support_send_to_sd": True,
            "support_bed_leveling": 0,
        }
        extruder = status.get("extruder", {})
        bed = status.get("heater_bed", {})
        if "temperature" in extruder:
            payload["nozzle_temper"] = extruder["temperature"]
        if "target" in extruder:
            payload["nozzle_target_temper"] = extruder["target"]
        if "temperature" in bed:
            payload["bed_temper"] = bed["temperature"]
        if "target" in bed:
            payload["bed_target_temper"] = bed["target"]
        if print_stats.get("filename"):
            payload["gcode_file"] = print_stats["filename"]
            payload["subtask_name"] = print_stats["filename"]
        progress = status.get("virtual_sdcard", {}).get("progress")
        if isinstance(progress, (int, float)):
            payload["mc_percent"] = max(0, min(100, round(progress * 100)))
        return payload

    def _lane_payload(self, response):
        lanes = response.get("result", {}).get("value", {})
        if not isinstance(lanes, dict):
            lanes = {}
        entries = []
        for value in lanes.values():
            if not isinstance(value, dict):
                continue
            try:
                index = int(value.get("lane", -1))
            except (TypeError, ValueError):
                continue
            if 0 <= index <= MAX_LANE_INDEX:
                entries.append((index, value))
        entries.sort(key=lambda item: item[0])
        max_index = max((index for index, _ in entries), default=-1)
        ams_units = []
        ams_bits = 0
        tray_bits = 0
        for ams_id in range((max_index + 4) // 4):
            ams_bits |= 1 << ams_id
            trays = []
            by_index = dict(entries)
            for slot in range(4):
                index = ams_id * 4 + slot
                value = by_index.get(index, {})
                material = str(value.get("material", "") or "")
                color = _normalize_color(value.get("color", ""))
                tray = {"id": str(slot), "tag_uid": "0000000000000000"}
                if material:
                    tray_bits |= 1 << index
                    tray["tray_info_idx"] = str(value.get("filament_id") or material)
                    tray["tray_type"] = material
                    tray["tray_color"] = color
                    tray["cols"] = [color]
                    tray["ctype"] = 1
                    if value.get("bed_temp"):
                        tray["bed_temp"] = str(value["bed_temp"])
                    if value.get("nozzle_temp"):
                        tray["nozzle_temp_max"] = str(value["nozzle_temp"])
                else:
                    tray.update({"tray_info_idx": "", "tray_type": "", "tray_color": "00000000", "tray_slot_placeholder": "1"})
                trays.append(tray)
            ams_units.append({"id": str(ams_id), "info": "0002", "tray": trays})
        return {"ams": ams_units, "ams_exist_bits": f"{ams_bits:X}", "tray_exist_bits": f"{tray_bits:X}"}

    def _emit_version(self, info, generation, dev_id):
        result = info.get("result", {}) if isinstance(info, dict) else {}
        with self._lock:
            version = str(result.get("moonraker_version", self._server_version))
        self._emit_message({"info": {"command": "get_version", "module": [{"name": "ota", "sw_ver": version}]}}, dev_id, generation)

    def _emit_connect(self, status, dev_id, message, generation):
        with self._lock:
            callback = self._on_local_connect if self._is_current_locked(generation, dev_id) else None
        if callback:
            callback(status, dev_id, message)

    def _emit_message(self, payload, dev_id, generation):
        with self._lock:
            callback = self._on_local_message if self._is_current_locked(generation, dev_id) else None
        if callback:
            callback(dev_id, json.dumps(payload, separators=(",", ":")))

    def _report_error(self, generation, base_url, dev_id, message, failed):
        if not self._is_current(generation, dev_id):
            return
        if failed:
            self._emit_connect(1, dev_id, message, generation)
        with self._lock:
            callback = self._on_server_error if self._is_current_locked(generation, dev_id) else None
        if callback:
            callback(base_url, 0)

    def _is_current_locked(self, generation, dev_id):
        return self._generation == generation and self._dev_id == dev_id and not self._stop.is_set()

    def _is_current(self, generation, dev_id):
        with self._lock:
            return self._is_current_locked(generation, dev_id)

    def _active_print_endpoint(self):
        try:
            preset = orca.host.preset_bundle().current_printer_preset()
            return (preset.config_value("print_host") or "", preset.config_value("printhost_port") or "")
        except Exception:
            return "", ""

    def _connection_snapshot(self, expected_dev_id=None):
        with self._lock:
            generation = self._generation
            dev_id = self._dev_id
            base_url = self._base_url
            api_key = self._api_key
            ca_file = self._ca_file
            ready_generation = self._ready_generation
        if not expected_dev_id or not base_url or not dev_id or _normalize_dev_id(expected_dev_id) != _normalize_dev_id(dev_id):
            raise RuntimeError("PrusaRaker is not connected to the requested printer")
        if ready_generation != generation:
            raise RuntimeError("PrusaRaker has not completed its readiness probe")

        configured = self._read_config().get("base_url") or ""
        active, active_port = self._active_print_endpoint()
        if configured and _endpoint_key(configured) != _endpoint_key(base_url):
            raise RuntimeError("the configured printer endpoint changed; reconnect before printing")
        if active:
            if _endpoint_key(active, active_port) != _endpoint_key(base_url):
                raise RuntimeError("the active printer preset changed; reconnect before printing")
        elif not configured:
            raise RuntimeError("the active printer preset is unavailable")
        with self._lock:
            if not self._is_current_locked(generation, dev_id) or self._ready_generation != generation:
                raise RuntimeError("PrusaRaker connection changed during target validation")
        return generation, dev_id, base_url, api_key, ca_file

    def _upload_print(self, params, update_fn, cancel_fn, start):
        try:
            generation, dev_id, base_url, api_key, ca_file = self._connection_snapshot(getattr(params, "dev_id", "") or None)
        except Exception:
            return CONNECT_FAILED
        source = getattr(params, "dst_file", "") if os.path.isfile(getattr(params, "dst_file", "")) else getattr(params, "filename", "")
        if not source or not os.path.isfile(source):
            return ERR_FILE_NOT_FOUND
        if os.path.basename(source).lower() == "check_access_code.txt":
            if update_fn:
                update_fn(6, 100, "Connection verified")
            return SUCCESS
        if cancel_fn and cancel_fn():
            return ERR_CANCELLED
        temp_path = None
        try:
            source, name, temp_path = _prepare_upload(source, params)
            current = self._connection_snapshot(dev_id)
            if current[0] != generation or current[2] != base_url:
                return CONNECT_FAILED
            if update_fn:
                update_fn(0, 0, "Preparing...")
                update_fn(1, 0, "Uploading G-code...")
            guard = lambda: self._connection_snapshot(dev_id)[0] == generation
            queued = None
            if start and self._queue_print_mode() != "off":
                queued = self._upload_and_queue(params, source, name, generation, dev_id, base_url, api_key, ca_file, cancel_fn, guard, update_fn, self._queue_print_mode())
            if queued is not None:
                if update_fn:
                    update_fn(6, 100, "Print queued")
                return SUCCESS
            response = self._upload_multipart(source, name, start, cancel_fn, guard, base_url, api_key, ca_file)
            if update_fn:
                update_fn(6, 100, "Print queued" if start else "File uploaded")
            return SUCCESS
        except StaleConnection:
            return CONNECT_FAILED
        except UploadCancelled:
            return ERR_CANCELLED
        except (OSError, zipfile.BadZipFile, ValueError):
            return ERR_FILE_NOT_FOUND
        except Exception as error:
            self._report_error(generation if "generation" in locals() else self._generation, base_url if "base_url" in locals() else "", dev_id if "dev_id" in locals() else "", str(error), failed=False)
            return ERR_UPLOAD
        finally:
            if temp_path:
                try:
                    os.remove(temp_path)
                except OSError:
                    pass

    def _upload_multipart(self, source, name, start, cancel_fn, guard_fn, base_url, api_key, ca_file):
        parsed = urllib.parse.urlsplit(self._url(base_url, "/server/files/upload"))
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError("upload URL is invalid")
        connection_type = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
        kwargs = {"timeout": 300}
        if parsed.scheme == "https" and ca_file:
            kwargs["context"] = ssl.create_default_context(cafile=ca_file)
        connection = connection_type(parsed.netloc, **kwargs)
        boundary = "----PrusaRaker" + uuid.uuid4().hex
        fields = [("root", "gcodes"), ("print", "true" if start else "false")]
        prefix = b"".join(
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"\r\n\r\n{value}\r\n".encode()
            for key, value in fields
        )
        extension = ".bgcode" if str(name).lower().endswith(".bgcode") else ".gcode"
        filename = _safe_upload_name(name, extension) or ("print" + extension)
        file_header = (
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\n"
            "Content-Type: application/octet-stream\r\n\r\n"
        ).encode()
        suffix = f"\r\n--{boundary}--\r\n".encode()
        size = os.path.getsize(source)
        headers = self._headers(api_key)
        headers.update({"Content-Type": f"multipart/form-data; boundary={boundary}", "Content-Length": str(len(prefix) + len(file_header) + size + len(suffix))})
        try:
            if guard_fn and not guard_fn():
                raise StaleConnection()
            connection.request("POST", parsed.path or "/", headers=headers)
            connection.send(prefix)
            connection.send(file_header)
            with open(source, "rb") as handle:
                while True:
                    if cancel_fn and cancel_fn():
                        raise UploadCancelled()
                    chunk = handle.read(1024 * 1024)
                    if not chunk:
                        break
                    connection.send(chunk)
                    if guard_fn and not guard_fn():
                        raise StaleConnection()
            with self._dispatch_lock:
                if (cancel_fn and cancel_fn()) or (guard_fn and not guard_fn()):
                    if cancel_fn and cancel_fn():
                        raise UploadCancelled()
                    raise StaleConnection()
                connection.send(suffix)
            response = connection.getresponse()
            body = response.read()
            if response.status < 200 or response.status >= 300:
                raise RuntimeError(f"HTTP {response.status}: {body[:200].decode(errors='replace')}")
            return json.loads(body.decode("utf-8")) if body else {}
        finally:
            connection.close()


def _resolve_api_key(value, config):
    """Resolve the machine credential to the real API credential.

    The bind dialog accepts an alphanumeric access code; the plugin maps it
    through the config `access_key_map` (access code -> API key). Values not in
    the map are used as-is.
    """
    if not value:
        return ""
    mapping = config.get("access_key_map", {}) if isinstance(config, dict) else {}
    if isinstance(mapping, dict) and value in mapping:
        mapped = mapping[value]
        return mapped if isinstance(mapped, str) and mapped else ""
    return value


def _normalize_dev_id(value):
    raw = str(value or "")
    parsed = urllib.parse.urlsplit("//" + raw)
    host = parsed.hostname or raw
    try:
        port = parsed.port
    except ValueError:
        return raw.lower()
    if port is None:
        return host.lower()
    return f"{host.lower()}:{port}"


def _endpoint_key(value, extra_port=""):
    validated = _validate_base_url(value)
    parsed = urllib.parse.urlsplit(validated)
    port = int(extra_port) if extra_port else (parsed.port or (443 if parsed.scheme == "https" else 80))
    return parsed.scheme.lower(), (parsed.hostname or "").lower(), port, parsed.path.rstrip("/")


def _endpoint_dev_id(value):
    parsed = urllib.parse.urlsplit(_validate_base_url(value))
    host = parsed.hostname or ""
    if parsed.port is None:
        return host
    if ":" in host and not host.startswith("["):
        host = "[" + host + "]"
    return f"{host}:{parsed.port}"


def _has_scheme(value):
    """True when value is already an http(s) URL (as opposed to a bare host:port)."""
    return str(value or "").strip().lower().startswith(("http:", "https:"))

def _validate_base_url(value):
    parsed = urllib.parse.urlsplit(value)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError("print_host must be an absolute HTTP(S) URL")
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError("print_host must not contain credentials, query, or fragment")
    try:
        hostname = parsed.hostname
        port = parsed.port
    except ValueError as error:
        raise ValueError("print_host has an invalid host or port") from error
    if not hostname or any(char.isspace() for char in hostname) or (port is not None and not 1 <= port <= 65535):
        raise ValueError("print_host has an invalid host or port")
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path.rstrip("/"), "", ""))


def _safe_upload_name(value, extension):
    name = os.path.basename(str(value or "")).replace("\\", "_")
    name = re.sub(r'[\x00-\x1f\x7f"#;*/]', "_", name)
    for suffix in (".3mf", ".gcode", ".bgcode"):
        if name.lower().endswith(suffix):
            name = name[: -len(suffix)]
            break
    name = name.strip(". ")
    max_bytes = 245 - len(extension.encode("utf-8"))
    while name and len((name + extension).encode("utf-8")) > 245:
        name = name[:-1]
    name = name[:max_bytes]
    return (name or "print") + extension


def _safe_remote_name(value):
    raw = str(value or "")
    if "\\" in raw:
        return ""
    if raw.startswith("usb/"):
        raw = raw[4:]
    if not raw or "/" in raw or raw in {".", ".."}:
        return ""
    if re.search(r'[\x00-\x1f\x7f"#;*]', raw):
        return ""
    if raw[0] in ". " or raw != raw.strip():
        return ""
    return raw if len(raw.encode("utf-8")) <= 245 else ""


def _prepare_upload(source, params):
    if not source.lower().endswith(".3mf"):
        project = getattr(params, "project_name", "") or os.path.basename(source)
        extension = ".bgcode" if source.lower().endswith(".bgcode") else ".gcode"
        return source, _safe_upload_name(project, extension), None

    temp_path = None
    try:
        with zipfile.ZipFile(source) as archive:
            plate_index = getattr(params, "plate_index", 0)
            preferred = f"Metadata/plate_{plate_index}.gcode"
            candidates = [name for name in archive.namelist() if re.fullmatch(r"Metadata/plate_\d+\.gcode", name)]
            entry = preferred if preferred in archive.namelist() else candidates[0] if len(candidates) == 1 else None
            if not entry:
                raise ValueError(f"no unique G-code plate {plate_index} in {source}")
            with tempfile.NamedTemporaryFile(prefix="prusaraker-", suffix=".gcode", delete=False) as target:
                temp_path = target.name
                with archive.open(entry) as input_file:
                    shutil.copyfileobj(input_file, target)
        project = getattr(params, "project_name", "") or os.path.basename(source)
        return temp_path, _safe_upload_name(project, ".gcode"), temp_path
    except Exception:
        if temp_path:
            try:
                os.remove(temp_path)
            except OSError:
                pass
        raise


def _normalize_color(value):
    text = str(value or "").strip().lstrip("#")
    if text.lower().startswith("0x"):
        text = text[2:]
    if len(text) == 6 and all(char in "0123456789abcdefABCDEF" for char in text):
        text += "FF"
    if len(text) != 8 or not all(char in "0123456789abcdefABCDEF" for char in text):
        return "00000000"
    return text.upper()


def _origin_for(value):
    """Normalizes a URL (schemeless host:port accepted) and returns its origin."""
    if not value:
        return ""
    value = str(value).strip()
    if value and not _has_scheme(value):
        value = "http://" + value
    origin = _network_origin(value)
    return origin


def _network_origin(value):
    """Returns the scheme://host[:port] origin for a valid HTTP(S) URL."""
    try:
        validated = _validate_base_url(value)
    except Exception:
        return ""
    parsed = urllib.parse.urlsplit(validated)
    host = parsed.hostname or ""
    if not host:
        return ""
    port = parsed.port
    if port is None:
        return f"{parsed.scheme}://{host}"
    return f"{parsed.scheme}://{host}:{port}"


def _requested_network_urls(extra_urls=()):
    # The plugin server-side URL is host-scoped, so grant only the origins it
    # actually talks to: the preset's print_host plus the configured
    # base/connect URLs. This avoids granting arbitrary network access.
    origins = ["http://127.0.0.1", "http://localhost"]
    seen = {origin.lower() for origin in origins}
    try:
        preset = orca.host.preset_bundle().current_printer_preset()
        extra_urls = (preset.config_value("print_host") or "", *extra_urls)
    except Exception:
        pass
    for value in extra_urls:
        origin = _origin_for(value)
        if origin and origin.lower() not in seen:
            seen.add(origin.lower())
            origins.append(origin)
    return origins


def _request_permissions_for_local_deployment(extra_urls=()):
    # Likewise keep the filesystem grant limited to the system temporary directory.
    temp_dir = os.path.normpath(tempfile.gettempdir())
    temp_tree = temp_dir.rstrip(os.sep) + "/*"
    network_urls = _requested_network_urls(extra_urls)
    try:
        orca.request_permissions(
            network_http=network_urls,
            threading=True,
            fs_read=[temp_tree],
            fs_readwrite=[temp_tree],
            fs_create=[temp_dir],
            fs_delete=[temp_dir],
        )
    except TypeError:
        # Older Orca builds expose the seven-argument form and have no
        # separate create/delete permission bucket.
        orca.request_permissions(
            network=network_urls,
            threading=True,
            fs_read=[temp_tree],
            fs_readwrite=[temp_tree],
        )


@orca.plugin
class PrusaRakerPlugin(orca.base):
    def register_capabilities(self):
        config = {}
        try:
            value = json.loads(self.get_config())
            config = value if isinstance(value, dict) else {}
        except Exception:
            config = {}
        extra = [str(config.get(key, "")) for key in ("base_url", "connect_base_url")]
        _request_permissions_for_local_deployment(extra)
        orca.register_capability(PrusaRakerAgent)
