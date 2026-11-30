import importlib.util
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
