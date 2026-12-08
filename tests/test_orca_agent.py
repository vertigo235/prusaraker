import importlib.util
import json
import pathlib
import sys
import types
import unittest


ROOT = pathlib.Path(__file__).resolve().parents[1]


def load_agent():
    class PrinterAgentBase:
        def __init__(self):
            self.base_initialized = True

    printer_agent = types.SimpleNamespace(
        PrinterAgentBase=PrinterAgentBase,
        AgentInfo=lambda *values: values,
        FilamentSyncMode=types.SimpleNamespace(Pull=1, Subscription=2),
        CameraStreamMode=types.SimpleNamespace(None_=0),
    )
    orca = types.ModuleType("orca")
    orca.printer_agent = printer_agent
    orca.base = object
    orca.host = types.SimpleNamespace()
    orca.plugin = lambda cls: cls
    orca.register_capability = lambda cls: None
    orca.request_permissions = lambda **kwargs: None
    sys.modules["orca"] = orca

    spec = importlib.util.spec_from_file_location("orca_prusaraker_agent", ROOT / "orca_prusaraker_agent.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class AgentHelpersTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.agent_module = load_agent()

    def test_agent_calls_bound_base_constructor(self):
        agent = self.agent_module.PrusaRakerAgent()
        self.assertTrue(agent.base_initialized)

    def test_safe_remote_name_requires_usb_root_file(self):
        self.assertEqual(self.agent_module._safe_remote_name("usb/benchy.gcode"), "benchy.gcode")
        self.assertEqual(self.agent_module._safe_remote_name("usb/nested/benchy.gcode"), "")
        self.assertEqual(self.agent_module._safe_remote_name("usb/.benchy.gcode"), "")
        self.assertEqual(self.agent_module._safe_remote_name(""), "")

    def test_normalize_color(self):
        self.assertEqual(self.agent_module._normalize_color("#112233"), "112233FF")
        self.assertEqual(self.agent_module._normalize_color("0x11223344"), "11223344")
        self.assertEqual(self.agent_module._normalize_color("bad"), "00000000")

    def test_status_payload_maps_moonraker_state(self):
        agent = object.__new__(self.agent_module.PrusaRakerAgent)
        payload = agent._status_payload(
            {
                "print_stats": {"state": "printing", "filename": "benchy.gcode"},
                "virtual_sdcard": {"progress": 0.25},
                "extruder": {"temperature": 210, "target": 215},
                "heater_bed": {"temperature": 60, "target": 60},
            }
        )
        self.assertEqual(payload["gcode_state"], "RUNNING")
        self.assertEqual(payload["mc_print_stage"], 1)
        self.assertEqual(payload["mc_percent"], 25)
        self.assertEqual(payload["gcode_file"], "benchy.gcode")
        self.assertEqual(payload["nozzle_temper"], 210)

    def test_lane_payload_is_ams_parser_shape(self):
        agent = object.__new__(self.agent_module.PrusaRakerAgent)
        payload = agent._lane_payload({"result": {"value": {"lane0": {"lane": "0", "material": "PLA", "color": "#112233"}}}})
        self.assertEqual(payload["ams"][0]["tray"][0]["tray_type"], "PLA")
        self.assertEqual(payload["tray_exist_bits"], "1")


if __name__ == "__main__":
    unittest.main()


class QueueHandoffTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.agent_module = load_agent()

    def _agent(self, config=None):
        agent = object.__new__(self.agent_module.PrusaRakerAgent)
        cfg = config if config is not None else {}
        agent.get_config = lambda: json.dumps(cfg)
        return agent

    def test_queue_mode_defaults_to_auto(self):
        self.assertEqual(self._agent()._queue_print_mode(), "auto")

    def test_queue_mode_honors_off(self):
        self.assertEqual(self._agent({"queue_print": "off"})._queue_print_mode(), "off")

    def test_queue_mode_unknown_values_fall_back_to_auto(self):
        self.assertEqual(self._agent({"queue_print": "maybe"})._queue_print_mode(), "auto")

    def test_queue_target_requires_connect_base_url(self):
        agent = self._agent({"queue_printer_id": "79869dff-1e69-4cc1-ba47-290a07b601b5"})
        with self.assertRaises(ValueError):
            agent._queue_target()

    def test_queue_target_requires_printer_id(self):
        agent = self._agent({"connect_base_url": "http://127.0.0.1:8090"})
        with self.assertRaises(ValueError):
            agent._queue_target()

    def test_queue_target_rejects_invalid_url(self):
        agent = self._agent({"connect_base_url": "http://user:pass@127.0.0.1:8090", "queue_printer_id": "79869dff-1e69-4cc1-ba47-290a07b601b5"})
        with self.assertRaises(ValueError):
            agent._queue_target()

    def test_queue_target_returns_validated_base_and_id(self):
        agent = self._agent({"connect_base_url": "http://127.0.0.1:8090/", "queue_printer_id": "79869dff-1e69-4cc1-ba47-290a07b601b5"})
        base, printer_id = agent._queue_target()
        self.assertEqual(base, "http://127.0.0.1:8090")
        self.assertEqual(printer_id, "79869dff-1e69-4cc1-ba47-290a07b601b5")

    def test_add_to_queue_builds_route_for_target_printer(self):
        agent = self._agent({})
        seen = {}

        def fake_json_request(method, route, base_url, api_key, ca_file, body=None):
            seen["method"] = method
            seen["route"] = route
            seen["base_url"] = base_url
            seen["body"] = body
            return {}

        agent._json_request = fake_json_request
        agent._add_to_queue("http://127.0.0.1:8090", "79869dff-1e69-4cc1-ba47-290a07b601b5", "key", None, "benchy.bgcode")
        self.assertEqual(seen["method"], "POST")
        self.assertEqual(
            seen["route"],
            "/api/v1/modules/com.github.aux.prusa3d.simple-queue/printers/79869dff-1e69-4cc1-ba47-290a07b601b5/entries",
        )
        self.assertEqual(seen["body"], {"path": "usb/benchy.bgcode"})

    def test_queue_target_rejects_unsafe_printer_id(self):
        agent = self._agent({
            "connect_base_url": "http://127.0.0.1:8090",
            "queue_printer_id": "evil id/../../x",
        })
        with self.assertRaises(ValueError):
            agent._queue_target()

class QueueHandoffBehaviorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.agent_module = load_agent()

    def _agent(self, config=None):
        agent = object.__new__(self.agent_module.PrusaRakerAgent)
        cfg = config if config is not None else {}
        agent.get_config = lambda: json.dumps(cfg)
        return agent

    def test_on_mode_raises_on_missing_config(self):
        agent = self._agent({})
        with self.assertRaises(RuntimeError) as ctx:
            agent._upload_and_queue(None, "/tmp/x.bgcode", "x", 1, "d", "http://127.0.0.1:9", "key", None, None, None, None, "on")
        self.assertIn("connect_base_url", str(ctx.exception))

    def test_on_mode_raises_on_probe_failure(self):
        agent = self._agent({"connect_base_url": "http://127.0.0.1:8090", "queue_printer_id": "79869dff-1e69-4cc1-ba47-290a07b601b5"})
        agent._queue_available = lambda *a, **k: False
        with self.assertRaises(RuntimeError) as ctx:
            agent._upload_and_queue(None, "/tmp/x.bgcode", "x", 1, "d", "http://127.0.0.1:9", "key", None, None, None, None, "on")
        self.assertIn("not available", str(ctx.exception))

    def test_auto_mode_falls_back_on_missing_config(self):
        agent = self._agent({})
        result = agent._upload_and_queue(None, "/tmp/x.bgcode", "x", 1, "d", "http://127.0.0.1:9", "key", None, None, None, None, "auto")
        self.assertIsNone(result)

    def test_auto_mode_falls_back_on_probe_failure(self):
        agent = self._agent({"connect_base_url": "http://127.0.0.1:8090", "queue_printer_id": "79869dff-1e69-4cc1-ba47-290a07b601b5"})
        agent._queue_available = lambda *a, **k: False
        result = agent._upload_and_queue(None, "/tmp/x.bgcode", "x", 1, "d", "http://127.0.0.1:9", "key", None, None, None, None, "auto")
        self.assertIsNone(result)

    def test_landed_upload_that_fails_add_raises_landed_message(self):
        agent = self._agent({"connect_base_url": "http://127.0.0.1:8090", "queue_printer_id": "79869dff-1e69-4cc1-ba47-290a07b601b5"})
        agent._queue_available = lambda *a, **k: True
        agent._upload_multipart = lambda *a, **k: {"queue_id": "q-1"}
        agent._wait_for_upload = lambda *a, **k: None
        def bad(*a, **k):
            raise RuntimeError("HTTP 409 from Prusa Connect")
        agent._add_to_queue = bad
        with self.assertRaises(RuntimeError) as ctx:
            agent._upload_and_queue(None, "/tmp/x.bgcode", "x", 1, "d", "http://127.0.0.1:9", "key", None, None, None, None, "on")
        self.assertIn("file reached the printer but could not be added to the queue", str(ctx.exception))

    def test_queued_path_performs_one_upload(self):
        agent = self._agent({"connect_base_url": "http://127.0.0.1:8090", "queue_printer_id": "79869dff-1e69-4cc1-ba47-290a07b601b5"})
        agent._queue_available = lambda *a, **k: True
        calls = {"upload": 0, "wait": 0, "add": 0}
        agent._upload_multipart = lambda *a, **k: calls.__setitem__("upload", calls["upload"] + 1) or {"queue_id": "q-1"}
        agent._wait_for_upload = lambda *a, **k: calls.__setitem__("wait", calls["wait"] + 1)
        def add(*a, **k):
            calls["add"] += 1
        agent._add_to_queue = add
        agent._upload_and_queue(None, "/tmp/x.bgcode", "x", 1, "d", "http://127.0.0.1:9", "key", None, None, None, None, "on")
        self.assertEqual(calls, {"upload": 1, "wait": 1, "add": 1})

    def test_wait_for_upload_waits_until_queue_job_disappears(self):
        agent = self._agent({})
        responses = iter([
            {"result": {"jobs": [{"queue_id": "q-1", "status": "processing"}]}},
            {"result": {"jobs": []}},
        ])
        agent._json_request = lambda *a, **k: next(responses)
        sleeps = []
        agent._wait_for_upload("http://127.0.0.1:8090", "key", None, "q-1", sleep_fn=sleeps.append)
        self.assertEqual(sleeps, [self.agent_module.QUEUE_POLL_SECONDS])

    def test_wait_for_upload_rejects_failed_queue_job(self):
        agent = self._agent({})
        agent._json_request = lambda *a, **k: {"result": {"jobs": [{"queue_id": "q-1", "status": "failed", "error": "bad file"}]}}
        with self.assertRaises(RuntimeError) as ctx:
            agent._wait_for_upload("http://127.0.0.1:8090", "key", None, "q-1", sleep_fn=lambda _: None)
        self.assertIn("bad file", str(ctx.exception))

    def test_printer_id_rejects_dot_segments(self):
        for bad in (".", "..", "a..b"):
            agent = self._agent({"connect_base_url": "http://127.0.0.1:8090", "queue_printer_id": bad})
            with self.assertRaises(ValueError, msg=f"printer id {bad!r} rejected"):
                agent._queue_target()

    def test_connect_base_url_error_mentions_connect_base_url(self):
        agent = self._agent({"connect_base_url": "http://user:pass@127.0.0.1:8090", "queue_printer_id": "79869dff-1e69-4cc1-ba47-290a07b601b5"})
        with self.assertRaises(ValueError) as ctx:
            agent._queue_target()
        self.assertIn("connect_base_url", str(ctx.exception))
        self.assertNotIn("user:pass", str(ctx.exception))

    def test_cancel_before_probe_raises_upload_cancelled(self):
        agent = self._agent({})
        agent._json_request = lambda *a, **k: {}
        with self.assertRaises(self.agent_module.UploadCancelled):
            agent._queue_available("http://127.0.0.1:8090", "79869dff-1e69-4cc1-ba47-290a07b601b5", "key", None, lambda: True)

    def test_cancel_after_probe_raises_upload_cancelled(self):
        agent = self._agent({})
        # cancel() returns False on the pre-probe check, then True on the post-probe check
        check_state = iter([False, True])
        agent._json_request = lambda *a, **k: {}
        def cancel():
            return next(check_state)
        with self.assertRaises(self.agent_module.UploadCancelled):
            agent._queue_available("http://127.0.0.1:8090", "79869dff-1e69-4cc1-ba47-290a07b601b5", "key", None, cancel)

    def test_failed_probe_with_cancel_raises_upload_cancelled(self):
        agent = self._agent({})
        agent._json_request = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("unreachable"))
        check_state = iter([False, True])
        with self.assertRaises(self.agent_module.UploadCancelled):
            agent._queue_available("http://127.0.0.1:8090", "79869dff-1e69-4cc1-ba47-290a07b601b5", "key", None, lambda: next(check_state))


class PermissionRequestTests(unittest.TestCase):
    def test_local_permissions_use_new_signature_when_available(self):
        m = load_agent()
        calls = []
        m.orca.request_permissions = lambda **kwargs: calls.append(kwargs)
        m._request_permissions_for_local_deployment()
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["network_http"], ["http://127.0.0.1", "http://localhost"])
        self.assertEqual(len(calls[0]["fs_create"]), 1)
        self.assertEqual(len(calls[0]["fs_delete"]), 1)

    def test_requested_network_urls_adds_preset_origin(self):
        m = load_agent()
        preset = types.SimpleNamespace(
            config_value=lambda key: {"print_host": "http://192.168.1.15:8090/api/v1/modules/com.github.aux.vertigo235.prusaraker/GUID-1"}.get(key)
        )
        m.orca.host.preset_bundle = lambda: types.SimpleNamespace(current_printer_preset=lambda: preset)
        urls = m._requested_network_urls(["", "http://connect.example.com:12345/ignored"])
        self.assertIn("http://192.168.1.15:8090", urls)
        self.assertIn("http://connect.example.com:12345", urls)
        self.assertEqual(urls[0], "http://127.0.0.1")

    def test_requested_network_urls_ignores_invalid_preset(self):
        m = load_agent()
        preset = types.SimpleNamespace(
            config_value=lambda key: {"print_host": "not a host with spaces"}.get(key)
        )
        m.orca.host.preset_bundle = lambda: types.SimpleNamespace(current_printer_preset=lambda: preset)
        urls = m._requested_network_urls([])
        self.assertEqual(urls, ["http://127.0.0.1", "http://localhost"])

    def test_requested_network_urls_grants_schemeless_preset_origin(self):
        m = load_agent()
        preset = types.SimpleNamespace(
            config_value=lambda key: {"print_host": "192.168.1.15:8068"}.get(key)
        )
        m.orca.host.preset_bundle = lambda: types.SimpleNamespace(current_printer_preset=lambda: preset)
        urls = m._requested_network_urls([])
        self.assertIn("http://192.168.1.15:8068", urls)

    def test_requested_network_urls_deduplicates_localhost_preset(self):
        m = load_agent()
        preset = types.SimpleNamespace(
            config_value=lambda key: {"print_host": "http://localhost:8090/api/v1/modules/com.github.aux.vertigo235.prusaraker/GUID-1"}.get(key)
        )
        m.orca.host.preset_bundle = lambda: types.SimpleNamespace(current_printer_preset=lambda: preset)
        urls = m._requested_network_urls([])
        self.assertEqual(urls, ["http://127.0.0.1", "http://localhost", "http://localhost:8090"])

    def test_schemeless_preset_host_defaults_to_http(self):
        m = load_agent()
        preset = types.SimpleNamespace(
            config_value=lambda key: {"print_host": "192.168.1.15:8068"}.get(key)
        )
        m.orca.host.preset_bundle = lambda: types.SimpleNamespace(current_printer_preset=lambda: preset)
        agent = m.PrusaRakerAgent()
        params = types.SimpleNamespace(
            dev_id="192.168.1.15:8068", host="192.168.1.15", port="8068",
            use_ssl=False, password="key", ca_file="",
        )
        self.assertEqual(agent._resolve_base_url(params), "http://192.168.1.15:8068")

    def test_connect_printer_accepts_schemeless_preset_host_by_default(self):
        m = load_agent()
        preset = types.SimpleNamespace(
            config_value=lambda key: {"print_host": "192.168.1.15:8068"}.get(key)
        )
        m.orca.host.preset_bundle = lambda: types.SimpleNamespace(current_printer_preset=lambda: preset)
        agent = m.PrusaRakerAgent()
        params = types.SimpleNamespace(
            dev_id="192.168.1.15:8068", host="192.168.1.15", port="8068",
            use_ssl=False, password="key", ca_file="",
        )
        self.assertEqual(agent.connect_printer(params), m.SUCCESS)

    def test_bound_device_takes_precedence_over_preset(self):
        m = load_agent()
        preset = types.SimpleNamespace(
            config_value=lambda key: {"print_host": "http://preset.example.com:8090/path/GUID"}.get(key)
        )
        m.orca.host.preset_bundle = lambda: types.SimpleNamespace(current_printer_preset=lambda: preset)
        agent = m.PrusaRakerAgent()
        bind_target = types.SimpleNamespace()
        agent.bind_detect("192.168.1.15:8068", None, bind_target)
        params = types.SimpleNamespace(
            dev_id="192.168.1.15:8068", host="192.168.1.15", port="8068",
            use_ssl=False, password="key", ca_file="",
        )
        url = agent._resolve_base_url(params)
        self.assertEqual(url, "http://192.168.1.15:8068")

    def test_bound_device_accepts_full_url(self):
        m = load_agent()
        agent = m.PrusaRakerAgent()
        agent.bind_detect(
            "http://192.168.1.15:8090/api/v1/modules/com.github.aux.vertigo235.prusaraker/GUID-1",
            None, types.SimpleNamespace(),
        )
        params = types.SimpleNamespace(
            dev_id="192.168.1.15:8090", host="192.168.1.15", port="8090",
            use_ssl=False, password="key", ca_file="",
        )
        url = agent._resolve_base_url(params)
        self.assertTrue(url.startswith("http://192.168.1.15:8090/api/v1/modules/"))

    def test_bound_device_mismatch_falls_through_to_preset(self):
        m = load_agent()
        preset = types.SimpleNamespace(
            config_value=lambda key: {"print_host": "http://preset.example.com:8090/path/GUID"}.get(key)
        )
        m.orca.host.preset_bundle = lambda: types.SimpleNamespace(current_printer_preset=lambda: preset)
        agent = m.PrusaRakerAgent()
        agent.bind_detect("192.168.1.15:8068", None, types.SimpleNamespace())
        params = types.SimpleNamespace(
            dev_id="preset.example.com:8090", host="preset.example.com", port="8090",
            use_ssl=False, password="key", ca_file="",
        )
        url = agent._resolve_base_url(params)
        self.assertTrue(url.startswith("http://preset.example.com:8090/"))

    def test_disconnect_clears_bound_device(self):
        m = load_agent()
        agent = m.PrusaRakerAgent()
        agent.bind_detect("192.168.1.15:8068", None, types.SimpleNamespace())
        agent.disconnect_printer()
        self.assertEqual(agent._bound_dev_id, "")

    def test_local_permissions_fall_back_to_legacy_signature(self):
        m = load_agent()
        calls = []
        def legacy_only(**kwargs):
            calls.append(kwargs)
            if "fs_create" in kwargs or "fs_delete" in kwargs:
                raise TypeError("unsupported keywords")
        m.orca.request_permissions = legacy_only
        m._request_permissions_for_local_deployment()
        self.assertEqual(calls[0]["network_http"], ["http://127.0.0.1", "http://localhost"])
        self.assertEqual(calls[1]["network"], ["http://127.0.0.1", "http://localhost"])
        self.assertNotIn("fs_create", calls[1])

class CredentialAliasTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.m = load_agent()

    def test_access_code_maps_to_api_key(self):
        key = self.m._resolve_api_key("bindcode123456", {"access_key_map": {"bindcode123456": "pcl_realkey"}})
        self.assertEqual(key, "pcl_realkey")

    def test_unknown_credential_passes_through_unchanged(self):
        self.assertEqual(self.m._resolve_api_key("pcl_directkey", {"access_key_map": {}}), "pcl_directkey")

    def test_empty_credential_stays_empty(self):
        self.assertEqual(self.m._resolve_api_key("", {"access_key_map": {}}), "")

    def test_malformed_mapping_falls_back_to_identity(self):
        self.assertEqual(self.m._resolve_api_key("somecode", {"access_key_map": "not-a-dict"}), "somecode")


class BindDetectTests(unittest.TestCase):
    def _agent(self):
        m = load_agent()
        agent = m.PrusaRakerAgent()
        agent.get_config = lambda: "{}"
        agent.orca_host = types.SimpleNamespace(preset_bundle=lambda: None)
        return agent

    def test_detect_dev_id_is_host_port_for_full_url(self):
        agent = self._agent()
        detect = types.SimpleNamespace()
        agent.bind_detect("http://192.168.1.15:8090/foo", "", detect)
        self.assertEqual(detect.dev_id, "192.168.1.15:8090")

    def test_detect_dev_id_is_unchanged_for_bare_host_port(self):
        agent = self._agent()
        detect = types.SimpleNamespace()
        agent.bind_detect("192.168.1.15:8090", "", detect)
        self.assertEqual(detect.dev_id, "192.168.1.15:8090")

    def test_bind_detect_preserves_full_url_in_bound_dev_id(self):
        agent = self._agent()
        detect = types.SimpleNamespace()
        agent.bind_detect("http://192.168.1.15:8090", "", detect)
        self.assertEqual(agent._bound_dev_id, "http://192.168.1.15:8090")

    def test_connect_with_full_url_bind_does_not_wipe_binding(self):
        m = load_agent()
        agent = self._agent()

        class FakeParams(types.SimpleNamespace):
            password = ""
            dev_id = "192.168.1.15:8090"
            ca_file = ""

        agent.bind_detect("http://192.168.1.15:8090", "", types.SimpleNamespace())

        def fake_run_connection(generation, stop, base_url, api_key, ca_file, dev_id):
            pass  # prevent polling immediately returning

        agent._run_connection = fake_run_connection
        agent._stop_connection(clear_binding=False)
        result = agent.connect_printer(FakeParams())
        self.assertEqual(result, m.SUCCESS)
        self.assertEqual(agent._bound_dev_id, "http://192.168.1.15:8090")

class IPv6NormalizationTests(unittest.TestCase):
    def test_ipv6_url_and_bare_form_normalize_consistently(self):
        m = load_agent()
        url = "http://[::1]/api/v1/modules/com.github.aux.vertigo235.prusaraker/PRINTER_ID"
        dev_id = m._endpoint_dev_id(url)
        self.assertEqual(m._normalize_dev_id(dev_id), m._normalize_dev_id("[::1]"))

    def test_ipv6_with_port_variants_normalize_consistently(self):
        m = load_agent()
        dev_id = m._endpoint_dev_id("http://[::1]:8090/path")
        self.assertEqual(m._normalize_dev_id(dev_id), m._normalize_dev_id("[::1]:8090"))
        self.assertEqual(m._normalize_dev_id(dev_id), m._normalize_dev_id("::1:8090"))

class PartialSchemeTests(unittest.TestCase):
    """A value with a scheme prefix but no slashes must not get a second one."""

    def test_schemeless_partial_http_value_gets_no_double_scheme(self):
        m = load_agent()
        self.assertEqual(m._origin_for("http:192.168.1.15:8077"), "")

    def test_init_origin_after_url_split(self):
        m = load_agent()
        # urlsplit drops the path after the colon but parses scheme fine with "://"
        # this is the value orca itself chokes on when it is passed verbatim
        self.assertTrue(m._has_scheme("http:192.168.1.15:8077"))
        self.assertTrue(m._has_scheme("https://host:443/x"))
        self.assertFalse(m._has_scheme("192.168.1.15:8077"))
        self.assertFalse(m._has_scheme("localhost:8090"))

    def test_resolve_base_url_does_not_double_partial_http_scheme(self):
        m = load_agent()
        preset = types.SimpleNamespace(
            config_value=lambda key: {"print_host": "http:192.168.1.15:8077"}.get(key)
        )
        m.orca.host.preset_bundle = lambda: types.SimpleNamespace(current_printer_preset=lambda: preset)
        agent = m.PrusaRakerAgent()
        params = types.SimpleNamespace(
            dev_id="192.168.1.15:8077", host="192.168.1.15", port="8077",
            use_ssl=False, password="key", ca_file="",
        )
        # "http:192..." is still malformed (missing slashes): the plugin must not
        # manufacture a new doubled-scheme URL out of it; the preset's host is
        # then simply not usable, and validation fails instead
        with self.assertRaises(Exception):
            agent._resolve_base_url(params)
