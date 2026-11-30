package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/prusa3d/prusa-connect/sdk/deviceapi"
	"github.com/prusa3d/prusa-connect/sdk/routesapi"
)

func TestLaneDataUsesFeederSlotsInStableOrder(t *testing.T) {
	raw := func(value string) json.RawMessage { return json.RawMessage(value) }
	d := deviceapi.Device{State: map[string]json.RawMessage{
		"/tools/0/type":              raw("\"FFF_PRINT_HEAD\""),
		"/tools/0/enabled":           raw("true"),
		"/tools/0/feeder/slot_count": raw("2"),
		"/tools/0.0/type":            raw("\"FFF_FEEDER_SLOT\""),
		"/tools/0.0/enabled":         raw("true"),
		"/tools/0.0/material_package_instance/package/material/abbreviation":             raw("\"PLA\""),
		"/tools/0.0/material_package_instance/package/material/primary_color/color_rgba": raw("\"#FF0000FF\""),
		"/tools/0.1/type":    raw("\"FFF_FEEDER_SLOT\""),
		"/tools/0.1/enabled": raw("true"),
		"/tools/0.1/material_package_instance/package/material/abbreviation": raw("\"PETG\""),
	}}

	got := laneData(d, map[string]string{"pla": "OFkR8E2c", "petg": "PINDX008"})
	if got["lane0"].(map[string]any)["material"] != "PLA" {
		t.Fatalf("lane0 = %#v", got["lane0"])
	}
	if got["lane0"].(map[string]any)["color"] != "#FF0000FF" {
		t.Fatalf("lane0 color = %#v", got["lane0"])
	}
	if got["lane1"].(map[string]any)["material"] != "PETG" {
		t.Fatalf("lane1 = %#v", got["lane1"])
	}
	if got["lane0"].(map[string]any)["filament_id"] != "OFkR8E2c" {
		t.Fatalf("lane0 filament_id = %#v", got["lane0"])
	}
	if got["lane1"].(map[string]any)["filament_id"] != "PINDX008" {
		t.Fatalf("lane1 filament_id = %#v", got["lane1"])
	}
}

func TestLaneDataExposesOneHeadWithoutAFeeder(t *testing.T) {
	raw := func(value string) json.RawMessage { return json.RawMessage(value) }
	d := deviceapi.Device{State: map[string]json.RawMessage{
		"/tools/0/type":    raw("\"FFF_PRINT_HEAD\""),
		"/tools/0/enabled": raw("true"),
		"/tools/0/material_package_instance/package/material/abbreviation": raw("\"PLA\""),
	}}
	got := laneData(d, map[string]string{"pla": "OFkR8E2c"})
	if len(got) != 1 || got["lane0"].(map[string]any)["material"] != "PLA" {
		t.Fatalf("lane data = %#v", got)
	}
	if got["lane0"].(map[string]any)["filament_id"] != "OFkR8E2c" {
		t.Fatalf("lane0 filament_id = %#v", got["lane0"])
	}
}

func TestSDCardPrintFilename(t *testing.T) {
	if got, ok := sdcardPrintFilename(`SDCARD_PRINT_FILE FILENAME="benchy.gcode"`); !ok || got != "benchy.gcode" {
		t.Fatalf("sdcardPrintFilename() = %q, %v", got, ok)
	}
	if _, ok := sdcardPrintFilename(`SDCARD_PRINT_FILE FILENAME="../benchy.gcode"`); ok {
		t.Fatal("accepted a non-root filename")
	}
	if _, ok := sdcardPrintFilename(`SDCARD_PRINT_FILEFILENAME="benchy.gcode"`); ok {
		t.Fatal("accepted a command without a separator")
	}
	if _, ok := sdcardPrintFilename("SDCARD_PRINT_FILE \nFILENAME=\"benchy.gcode\""); ok {
		t.Fatal("accepted a multiline command")
	}
}

func TestStrictFilenameRejectsNonRootPaths(t *testing.T) {
	for _, name := range []string{"/", "usb/benchy.gcode", `usb\\benchy.gcode`, ".benchy.gcode", "part*.gcode", "part\t.gcode", "part.gcode ", strings.Repeat("a", 246)} {
		if _, err := strictFilename(name); err == nil {
			t.Errorf("strictFilename(%q) accepted", name)
		}
	}
}

func TestSafeFilenameRejectsEmptyAndAcceptsBasename(t *testing.T) {
	if got, err := safeFilename("folder\\benchy.gcode"); err != nil || got != "benchy.gcode" {
		t.Fatalf("safeFilename() = %q, %v", got, err)
	}
	for _, name := range []string{"", ".", "..", "bad\x00name"} {
		if _, err := safeFilename(name); err == nil {
			t.Errorf("safeFilename(%q) accepted", name)
		}
	}
}

func TestOpenAPIFragmentIsValid(t *testing.T) {
	if _, err := routesapi.ParseFragment(openAPI); err != nil {
		t.Fatal(err)
	}
}

func TestLaneDataLeavesUnmappedMaterialsAlone(t *testing.T) {
	raw := func(value string) json.RawMessage { return json.RawMessage(value) }
	d := deviceapi.Device{State: map[string]json.RawMessage{
		"/tools/0/type":    raw("\"FFF_PRINT_HEAD\""),
		"/tools/0/enabled": raw("true"),
		"/tools/0/material_package_instance/package/material/abbreviation": raw("\"ABS\""),
	}}
	got := laneData(d, map[string]string{"pla": "OFkR8E2c"})
	if _, ok := got["lane0"].(map[string]any)["filament_id"]; ok {
		t.Fatalf("unexpected filament_id = %#v", got["lane0"])
	}
}

func TestNormalizeFilamentIDs(t *testing.T) {
	got, err := normalizeFilamentIDs(map[string]string{"  PETG ": " PINDX008 ", "pla": "OFkR8E2c"})
	if err != nil {
		t.Fatal(err)
	}
	if got["petg"] != "PINDX008" || got["pla"] != "OFkR8E2c" {
		t.Fatalf("normalized IDs = %#v", got)
	}
	if _, err := normalizeFilamentIDs(map[string]string{"PETG": ""}); err == nil {
		t.Fatal("accepted an empty filament ID")
	}
	if _, err := normalizeFilamentIDs(map[string]string{"PETG": "PINDX008", "petg": "OFkR8E2c"}); err == nil {
		t.Fatal("accepted conflicting filament IDs for one material")
	}
}
