# /// script
# requires-python = ">=3.12"
#
# [tool.orcaslicer.plugin]
# name = "PrusaRaker Printer Agent"
# description = "Connects OrcaSlicer to PrusaRaker through the full Moonraker host URL."
# author = "vertigo235"
# version = "0.1.0"
# ///
"""Python printer agent for the PrusaRaker Moonraker-compatible module.

Unlike the built-in Moonraker agent, this agent keeps the full ``print_host``
URL from the active printer preset. The path therefore carries the Prusa
printer ID without requiring a per-printer listener port.
"""

from __future__ import annotations

import http.client
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import orca


SUCCESS = 0
ERR_FILE_NOT_FOUND = -14
ERR_CANCELLED = -18
ERR_UPLOAD = -4020
ERR_UNSUPPORTED = -7010


class PrusaRakerAgent(orca.printer_agent.PrinterAgentBase):
    """A synchronous HTTP adapter with a polling status/AMS subscription."""

    def __init__(self):
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._poller = None
        self._base_url = ""
        self._api_key = ""
        self._dev_id = ""
        self._selected_machine = ""
        self._on_local_connect = None
        self._on_printer_connected = None
        self._on_local_message = None
        self._on_ssdp = None
        self._on_server_error = None

    def get_name(self):
        return "PrusaRaker Moonraker Agent"

    def get_agent_info(self):
        return orca.printer_agent.AgentInfo(
            "prusaraker",
            "PrusaRaker",
            "0.1.0",
            "Moonraker-compatible Prusa Connect printer agent",
        )

    def get_filament_sync_mode(self):
        # The agent polls lane_data and emits the normal LAN callback. The host
        # treats this as subscription mode and reloads AMS data after parsing it.
        return orca.printer_agent.FilamentSyncMode.Subscription

    def connect_printer(self, params):
        self.disconnect_printer()
        base_url = self._resolve_base_url(params)
        if not base_url:
            return -2

        with self._lock:
            self._base_url = base_url.rstrip("/")
            self._api_key = params.password or ""
            self._dev_id = params.dev_id
            self._selected_machine = params.dev_id
            self._stop = threading.Event()

        try:
            self._json_request("GET", "/server/info")
            self._emit_status()
            self._emit_lanes()
        except Exception as error:
            self._report_error(str(error))
            return -2

        with self._lock:
            self._poller = threading.Thread(target=self._poll, name="prusaraker-agent", daemon=True)
            self._poller.start()
            local_connect = self._on_local_connect
            connected = self._on_printer_connected
            dev_id = self._dev_id
        if local_connect:
            local_connect(0, dev_id, "0")
        if connected:
            connected(dev_id)
        return SUCCESS

    def disconnect_printer(self):
        with self._lock:
            stop = self._stop
            poller = self._poller
            dev_id = self._dev_id
            local_connect = self._on_local_connect
            self._poller = None
            self._base_url = ""
        stop.set()
        if poller and poller is not threading.current_thread():
            poller.join(timeout=2)
        if local_connect and dev_id:
            local_connect(2, dev_id, "disconnected")
        return SUCCESS

    def start_discovery(self, start, sending):
        # Preset-backed connections supply the URL. Discovery is intentionally
        # passive; this agent does not scan the local network.
        return True

    def bind_detect(self, dev_ip, sec_link, detect):
        detect.dev_id = dev_ip
        detect.dev_name = dev_ip
        detect.connect_type = "lan"
        detect.bind_state = "free"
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
        # PrusaRaker currently exposes file upload/start rather than a generic
        # g-code command endpoint. Keep this explicit instead of pretending a
        # command succeeded.
        return ERR_UNSUPPORTED

    def start_local_print(self, params, update_fn, cancel_fn):
        return self._upload_print(params, update_fn, cancel_fn, True)

    def start_send_gcode_to_sdcard(self, params, update_fn, cancel_fn, wait_fn):
        return self._upload_print(params, update_fn, cancel_fn, False)

    def start_local_print_with_record(self, params, update_fn, cancel_fn, wait_fn):
        return self._upload_print(params, update_fn, cancel_fn, True)

    def start_print(self, params, update_fn, cancel_fn, wait_fn):
        return self._upload_print(params, update_fn, cancel_fn, True)

    def start_sdcard_print(self, params, update_fn, cancel_fn):
        return SUCCESS

    def get_camera_stream_mode(self):
        return orca.printer_agent.CameraStreamMode.None_

    def get_camera_url(self):
        return ""

    def fetch_filament_info(self, dev_id, sync_mode=orca.printer_agent.FilamentSyncMode.Pull):
        # Subscription mode is used because the host's pull callback returns
        # only bool; the normal local-message callback is what carries AMS data
        # into MachineObject and triggers the sidebar refresh.
        try:
            return self._emit_lanes()
        except Exception as error:
            self._report_error(str(error))
            return False

    def set_on_ssdp_msg_fn(self, callback):
        self._on_ssdp = callback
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

    def _resolve_base_url(self, params):
        config = self._read_config()
        configured = config.get("base_url", "")
        if configured:
            return configured.rstrip("/")

        try:
            preset = orca.host.preset_bundle().current_printer_preset()
            print_host = preset.config_value("print_host") or ""
            if print_host:
                return print_host.rstrip("/")
        except Exception:
            pass

        scheme = "https" if params.use_ssl else "http"
        host = params.host
        if not host:
            return ""
        port = (":" + params.port) if params.port else ""
        return f"{scheme}://{host}{port}"

    def _read_config(self):
        try:
            value = json.loads(self.get_config())
            return value if isinstance(value, dict) else {}
        except Exception:
            return {}

    def _url(self, route):
        with self._lock:
            base = self._base_url
        if not base:
            raise RuntimeError("PrusaRaker is not connected")
        return base + (route if route.startswith("/") else "/" + route)

    def _headers(self):
        with self._lock:
            key = self._api_key
        headers = {"Accept": "application/json"}
        if key:
            headers["X-Api-Key"] = key
        return headers

    def _json_request(self, method, route, body=None):
        data = None
        headers = self._headers()
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(self._url(route), data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                payload = response.read()
        except urllib.error.HTTPError as error:
            raise RuntimeError(f"HTTP {error.code} from PrusaRaker") from error
        return json.loads(payload.decode("utf-8")) if payload else {}

    def _poll(self):
        while not self._stop.wait(5):
            try:
                self._emit_status()
                self._emit_lanes()
            except Exception as error:
                self._report_error(str(error))

    def _emit_status(self):
        response = self._json_request(
            "GET",
            "/printer/objects/query?print_stats&virtual_sdcard&extruder&heater_bed&fan&toolhead",
        )
        status = response.get("result", {}).get("status", {})
        payload = {"print": self._status_payload(status)}
        self._emit_message(payload)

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

    def _emit_lanes(self):
        response = self._json_request("GET", "/server/database/item?namespace=lane_data")
        lanes = response.get("result", {}).get("value", {})
        if not isinstance(lanes, dict):
            return False
        entries = []
        for value in lanes.values():
            if not isinstance(value, dict):
                continue
            try:
                index = int(value.get("lane", -1))
            except (TypeError, ValueError):
                continue
            entries.append((index, value))
        if not entries:
            return False
        entries.sort(key=lambda item: item[0])
        max_index = max(index for index, _ in entries)
        by_index = {index: value for index, value in entries}
        ams_units = []
        ams_bits = 0
        tray_bits = 0
        for ams_id in range((max_index + 4) // 4):
            ams_bits |= 1 << ams_id
            trays = []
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
        payload = {"ams": {"ams": ams_units, "ams_exist_bits": f"{ams_bits:X}", "tray_exist_bits": f"{tray_bits:X}"}}
        self._emit_message(payload)
        return True

    def _emit_message(self, payload):
        with self._lock:
            callback = self._on_local_message
            dev_id = self._dev_id
        if callback and dev_id:
            callback(dev_id, json.dumps(payload, separators=(",", ":")))

    def _report_error(self, message):
        with self._lock:
            callback = self._on_server_error
            base = self._base_url
        if callback and base:
            callback(base, 0)

    def _upload_print(self, params, update_fn, cancel_fn, start):
        source = getattr(params, "dst_file", "") or getattr(params, "filename", "")
        if not source or not os.path.isfile(source):
            return ERR_FILE_NOT_FOUND
        if cancel_fn and cancel_fn():
            return ERR_CANCELLED
        name = os.path.basename(source)
        if update_fn:
            update_fn(0, 0, "Preparing...")
            update_fn(1, 0, "Uploading G-code...")
        try:
            self._upload_multipart(source, name, start, cancel_fn)
        except Exception as error:
            self._report_error(str(error))
            return ERR_UPLOAD
        if update_fn:
            update_fn(6, 100, "Print started" if start else "File uploaded")
        return SUCCESS

    def _upload_multipart(self, source, name, start, cancel_fn):
        parsed = urllib.parse.urlsplit(self._url("/server/files/upload"))
        connection_type = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
        connection = connection_type(parsed.netloc, timeout=300)
        boundary = "----PrusaRaker" + uuid.uuid4().hex
        fields = [("root", "gcodes"), ("print", "true" if start else "false")]
        prefix = b"".join(
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"\r\n\r\n{value}\r\n".encode()
            for key, value in fields
        )
        filename = name.replace('"', "_")
        file_header = (
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\n"
            "Content-Type: application/octet-stream\r\n\r\n"
        ).encode()
        suffix = f"\r\n--{boundary}--\r\n".encode()
        size = os.path.getsize(source)
        headers = self._headers()
        headers.update({"Content-Type": f"multipart/form-data; boundary={boundary}", "Content-Length": str(len(prefix) + len(file_header) + size + len(suffix))})
        connection.request("POST", parsed.path + (("?" + parsed.query) if parsed.query else ""), headers=headers)
        connection.send(prefix)
        connection.send(file_header)
        with open(source, "rb") as handle:
            while True:
                if cancel_fn and cancel_fn():
                    raise RuntimeError("upload cancelled")
                chunk = handle.read(1024 * 1024)
                if not chunk:
                    break
                connection.send(chunk)
        connection.send(suffix)
        response = connection.getresponse()
        body = response.read()
        if response.status < 200 or response.status >= 300:
            raise RuntimeError(f"HTTP {response.status}: {body[:200].decode(errors='replace')}")



def _normalize_color(value):
    text = str(value or "").strip().lstrip("#")
    if text.lower().startswith("0x"):
        text = text[2:]
    if len(text) == 6 and all(char in "0123456789abcdefABCDEF" for char in text):
        text += "FF"
    if len(text) != 8 or not all(char in "0123456789abcdefABCDEF" for char in text):
        return "00000000"
    return text.upper()


@orca.plugin
class PrusaRakerPlugin(orca.base):
    def register_capabilities(self):
        # The local deployment uses the server on localhost. The permission is
        # host-scoped, so this avoids granting arbitrary network access.
        orca.request_permissions(network=["http://127.0.0.1", "http://localhost"], threading=True, fs_read=["/tmp/*"])
        orca.register_capability(PrusaRakerAgent)
