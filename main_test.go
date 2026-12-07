package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prusa3d/prusa-connect/sdk/deviceapi"
	"github.com/prusa3d/prusa-connect/sdk/event"
	"github.com/prusa3d/prusa-connect/sdk/routesapi"
	"github.com/prusa3d/prusa-connect/sdk/wirerpc"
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

func TestM24ScriptRecognizesAttachedComments(t *testing.T) {
	for _, script := range []string{"M24", "M24 ; resume", "M24;resume", "M24S0", "M24.1"} {
		if !isM24Script(script) {
			t.Fatalf("isM24Script(%q) = false", script)
		}
	}
	for _, script := range []string{"M240", "M23"} {
		if isM24Script(script) {
			t.Fatalf("isM24Script(%q) = true", script)
		}
	}
}

func TestPrinterGateReservations(t *testing.T) {
	gate := &printerGate{finished: make(map[string]struct{})}
	generation, ok := gate.reconcileIdleAndReserve(0)
	if !ok {
		t.Fatal("first reservation was rejected")
	}
	if _, ok := gate.reconcileIdleAndReserve(0); ok {
		t.Fatal("second reservation was accepted")
	}
	if !gate.beginDispatch(generation) {
		t.Fatal("dispatch reservation was rejected")
	}
	if _, ok := gate.unresolvedGeneration(); ok {
		t.Fatal("in-flight dispatch was recoverable")
	}
	gate.finishDispatch(generation)
	if _, ok := gate.unresolvedGeneration(); !ok {
		t.Fatal("completed ambiguous dispatch was not recoverable")
	}
	if !gate.clearUnresolvedStart(generation, gate.revisionNow()) {
		t.Fatal("matching recovery was rejected")
	}
	if gate.clearUnresolvedStart(generation, gate.revisionNow()) {
		t.Fatal("stale recovery cleared a newer state")
	}
}

func TestCoverageLossInvalidatesChecksDuringDispatch(t *testing.T) {
	tracker := newEventTracker(nil)
	tracker.setCoverage(true)
	coverageID, err := tracker.waitCoverage(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	release, ok := tracker.beginDispatch(coverageID)
	if !ok {
		t.Fatal("dispatch did not acquire coverage")
	}
	held := true
	defer func() {
		if held {
			release()
		}
	}()
	lost := make(chan struct{})
	go func() {
		tracker.setCoverage(false)
		close(lost)
	}()
	select {
	case <-lost:
	case <-time.After(time.Second):
		t.Fatal("coverage loss waited for dispatch to finish")
	}
	if tracker.coverageCurrent(coverageID) {
		t.Fatal("old dispatch epoch survived coverage loss")
	}
	restored := make(chan struct{})
	go func() {
		tracker.setCoverage(true)
		close(restored)
	}()
	release()
	held = false
	select {
	case <-restored:
	case <-time.After(time.Second):
		t.Fatal("coverage restoration did not complete")
	}
	if !tracker.coverageCurrent(0) || tracker.coverageCurrent(coverageID) {
		t.Fatal("restoration reused the invalidated epoch")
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

func TestSameDestinationMatchesPrinterLongAndShortNames(t *testing.T) {
	file := deviceapi.File{
		Path:        "usb/MODEL~1.BGC",
		Name:        "MODEL~1.BGC",
		DisplayName: "model.gcode",
	}
	if !sameDestination(file, "usb/model.gcode") {
		t.Fatal("did not match the printer's long name")
	}
	if sameDestination(file, "usb/other.gcode") {
		t.Fatal("matched a different destination")
	}
	if match, ambiguous := destinationMatch(file, "usb/MODEL~1.BGC"); match || !ambiguous {
		t.Fatalf("short-name collision = match %v, ambiguous %v", match, ambiguous)
	}
}

func TestQueueHandoffRequestedByQuery(t *testing.T) {
	request := httptest.NewRequest("POST", "/printer/server/files/upload?"+queueHandoffQuery+"=1", nil)
	if !queueHandoffRequested(request) {
		t.Fatal("query handoff marker was not recognized")
	}
}

func TestEnqueueRejectsByteLimit(t *testing.T) {
	m := &module{queues: map[string]*printerQueue{"p": {running: true}}}
	if _, err := m.enqueueUpload(context.Background(), uploadJob{deviceID: "p", size: maxQueuedBytes + 1}); !errors.Is(err, errQueueFull) {
		t.Fatalf("enqueue error = %v", err)
	}
}

func TestEventTrackerReconcilesFastTransferAndPrintEvents(t *testing.T) {
	tracker := newEventTracker(nil)
	tracker.setCoverage(true)
	coverageID, err := tracker.waitCoverage(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	transfer, err := tracker.registerTransfer(coverageID)
	if err != nil {
		t.Fatal(err)
	}
	tracker.apply(testEvent(event.TypeDeviceTransferStarted, event.TransferStarted{
		TransferID: "transfer-1", Source: ".pcl-incoming/.upload-1", Destination: "usb/part.gcode", BytesTotal: 4,
	}))
	transfer.bind("transfer-1")
	tracker.apply(testEvent(event.TypeDeviceTransferSettled, event.TransferSettled{TransferID: "transfer-1", State: event.TransferDone}))
	select {
	case result := <-transfer.result:
		if result.state != event.TransferDone {
			t.Fatalf("transfer result = %#v", result)
		}
	default:
		t.Fatal("transfer settlement was not delivered")
	}
	late, err := tracker.registerTransfer(coverageID)
	if err != nil {
		t.Fatal(err)
	}
	tracker.apply(testEvent(event.TypeDeviceTransferSettled, event.TransferSettled{TransferID: "wrong", State: event.TransferDone}))
	late.bind("transfer-2")
	select {
	case result := <-late.result:
		t.Fatalf("wrong transfer delivered: %#v", result)
	default:
	}
	tracker.apply(testEvent(event.TypeDeviceTransferSettled, event.TransferSettled{TransferID: "transfer-2", State: event.TransferDone}))
	if result := <-late.result; result.state != event.TransferDone {
		t.Fatalf("late transfer result = %#v", result)
	}

	start := tracker.registerPrintStart("command-1")
	tracker.apply(testEvent(event.TypeDeviceJobStarted, event.JobStarted{CommandID: "command-1", JobID: "job-1", Path: "usb/part.gcode"}))
	select {
	case got := <-start.result:
		if got.jobID != "job-1" || got.interrupted {
			t.Fatalf("job ID = %#v", got)
		}
	default:
		t.Fatal("job start was not delivered")
	}
	tracker.apply(testEvent(event.TypeDeviceJobSettled, event.JobSettled{JobID: "job-1", Outcome: event.JobFinished}))
	settled := tracker.registerPrintSettlement("job-1")
	if got := <-settled; got.outcome != event.JobFinished || got.interrupted {
		t.Fatalf("job outcome = %#v", got)
	}
}

func testEvent(typ string, data any) json.RawMessage {
	body, _ := json.Marshal(data)
	raw, _ := json.Marshal(event.Envelope{Subject: "device:p", Type: typ, Data: body})
	return raw
}

func TestDiscardBlockedQueueRemovesHeadAndSource(t *testing.T) {
	dir := t.TempDir()
	source := ".pcl-incoming/.upload-head"
	fullSource := filepath.Join(dir, "print", source)
	if err := os.MkdirAll(filepath.Dir(fullSource), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fullSource, []byte("head"), 0o600); err != nil {
		t.Fatal(err)
	}
	queue := &printerQueue{
		blocked: true,
		jobs:    []*uploadJob{{id: "q-1", source: source, size: 4}},
		bytes:   4,
	}
	m := &module{data: dir, queues: map[string]*printerQueue{"p": queue}}
	if err := m.discardQueue("p", "q-1"); err != nil {
		t.Fatal(err)
	}
	if len(queue.jobs) != 0 || queue.bytes != 0 || queue.blocked {
		t.Fatalf("queue after discard = %#v", queue)
	}
	if _, err := os.Stat(fullSource); !os.IsNotExist(err) {
		t.Fatalf("staged source still exists: %v", err)
	}
}

func TestCurrentJobStartedRequiresTheSameDirectory(t *testing.T) {
	startedAt := time.Now()
	job := &deviceapi.Job{Path: "usb/sub/foo.gcode", Started: startedAt}
	if currentJobStarted(job, "usb/foo.gcode", startedAt) {
		t.Fatal("matched a job from another directory")
	}
	job.DisplayName = "foo.gcode"
	if currentJobStarted(job, "usb/foo.gcode", startedAt) {
		t.Fatal("matched a display name from another directory")
	}
	job.Path = "usb/FOO~1.GCO"
	job.DisplayName = "foo.gcode"
	if !currentJobStarted(job, "usb/foo.gcode", startedAt) {
		t.Fatal("did not match the same-directory FAT alias")
	}
}

func TestPrintSettlementRequiresFinishedOutcome(t *testing.T) {
	if err := requireFinishedPrint("job-1", "finished"); err != nil {
		t.Fatal(err)
	}
	if err := requireFinishedPrint("job-1", "failed"); err == nil {
		t.Fatal("accepted a failed print")
	}
	if err := requireFinishedPrint("job-1", ""); err == nil {
		t.Fatal("accepted an unknown print outcome")
	}
}

func TestLandedFileRequiresWritableMatchingSize(t *testing.T) {
	if err := landedFile(deviceapi.File{Size: 10}, 10, "usb/part.gcode"); err != nil {
		t.Fatal(err)
	}
	if err := landedFile(deviceapi.File{Size: 9}, 10, "usb/part.gcode"); err == nil {
		t.Fatal("accepted a file with the wrong size")
	}
	if err := landedFile(deviceapi.File{Size: 10, ReadOnly: true}, 10, "usb/part.gcode"); err == nil {
		t.Fatal("accepted a staged read-only file")
	}
}

func TestWaitForLandingAcceptsCompleteReadOnly(t *testing.T) {
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		if method != deviceapi.MethodFiles {
			t.Fatalf("unexpected RPC %s", method)
		}
		return queueReply(deviceapi.Listing{
			Entry: &deviceapi.File{Path: "usb", Folder: true},
			Items: []deviceapi.File{{Path: "usb/part.gcode", Name: "part.gcode", Size: 4, ReadOnly: true}},
			Total: 1,
		})
	})
	job := &uploadJob{deviceID: "p", name: "part.gcode", size: 4}

	if err := m.waitForLandingWithin(context.Background(), job, "usb/part.gcode", 100*time.Millisecond, time.Millisecond, false); err != nil {
		t.Fatalf("staged upload was rejected: %v", err)
	}
}

func TestWaitForWritableLandingWaitsForPreview(t *testing.T) {
	var calls int
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		if method != deviceapi.MethodFiles {
			t.Fatalf("unexpected RPC %s", method)
		}
		calls++
		return queueReply(deviceapi.Listing{
			Entry: &deviceapi.File{Path: "usb", Folder: true},
			Items: []deviceapi.File{{Path: "usb/part.gcode", Name: "part.gcode", Size: 4, ReadOnly: calls < 3}},
			Total: 1,
		})
	})
	job := &uploadJob{deviceID: "p", name: "part.gcode", size: 4}

	if err := m.waitForLandingWithin(context.Background(), job, "usb/part.gcode", 100*time.Millisecond, time.Millisecond, true); err != nil {
		t.Fatalf("wait for writable landing: %v", err)
	}
	if calls < 3 {
		t.Fatalf("print readiness succeeded after %d listing calls, want at least 3", calls)
	}
}

func TestWaitForWritableLandingReportsLastObservationOnTimeout(t *testing.T) {
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		if method != deviceapi.MethodFiles {
			t.Fatalf("unexpected RPC %s", method)
		}
		return queueReply(deviceapi.Listing{
			Entry: &deviceapi.File{Path: "usb", Folder: true},
			Items: []deviceapi.File{{Path: "usb/part.gcode", Name: "part.gcode", Size: 4, ReadOnly: true}},
			Total: 1,
		})
	})
	job := &uploadJob{deviceID: "p", name: "part.gcode", size: 4}

	err := m.waitForLandingWithin(context.Background(), job, "usb/part.gcode", 5*time.Millisecond, time.Millisecond, true)
	if err == nil || !strings.Contains(err.Error(), "timed out") || !strings.Contains(err.Error(), "read-only=true") {
		t.Fatalf("timeout error = %v", err)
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

func accessCodeTestModule(t *testing.T) *module {
	t.Helper()
	m := &module{data: t.TempDir()}
	return m
}

func TestAccessCodeGeneratedLazilyAndStable(t *testing.T) {
	m := accessCodeTestModule(t)
	code1, err := m.accessCodeFor("printer-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(code1) != accessCodeLength {
		t.Fatalf("code length = %d, want %d", len(code1), accessCodeLength)
	}
	for _, r := range code1 {
		if !('a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9') {
			t.Fatalf("code %q is not alphanumeric", code1)
		}
	}
	code2, err := m.accessCodeFor("printer-1")
	if err != nil {
		t.Fatal(err)
	}
	if code1 != code2 {
		t.Fatalf("code changed between calls: %s != %s", code1, code2)
	}
	other, err := m.accessCodeFor("printer-2")
	if err != nil {
		t.Fatal(err)
	}
	if other == code1 {
		t.Fatal("different printers share a code")
	}
}

func TestAccessCodePersistedAcrossModuleInstances(t *testing.T) {
	m := accessCodeTestModule(t)
	code1, err := m.accessCodeFor("printer-1")
	if err != nil {
		t.Fatal(err)
	}
	fresh := accessCodeTestModule(t)
	fresh.data = m.data
	code2, err := fresh.accessCodeFor("printer-1")
	if err != nil {
		t.Fatal(err)
	}
	if code1 != code2 {
		t.Fatal("persisted code did not survive module restart")
	}
}

func TestAccessCodeRotateChangesCode(t *testing.T) {
	m := accessCodeTestModule(t)
	code1, err := m.accessCodeFor("printer-1")
	if err != nil {
		t.Fatal(err)
	}
	code2, err := m.rotateAccessCode("printer-1")
	if err != nil {
		t.Fatal(err)
	}
	if code1 == code2 {
		t.Fatal("rotated code equals the previous code")
	}
	code3, err := m.accessCodeFor("printer-1")
	if err != nil {
		t.Fatal(err)
	}
	if code2 != code3 {
		t.Fatal("post-rotate read did not return the rotated code")
	}
}
