package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prusa3d/prusa-connect/sdk/accessapi"
	"github.com/prusa3d/prusa-connect/sdk/busapi"
	"github.com/prusa3d/prusa-connect/sdk/deviceapi"
	"github.com/prusa3d/prusa-connect/sdk/event"
	"github.com/prusa3d/prusa-connect/sdk/wirerpc"
)

type queueCaller func(context.Context, wirerpc.Method, any) (json.RawMessage, error)

func (f queueCaller) Call(ctx context.Context, method wirerpc.Method, params any) (json.RawMessage, error) {
	return f(ctx, method, params)
}

func queueReply(value any) (json.RawMessage, error) {
	return json.Marshal(value)
}

func queueTestModule(t *testing.T, call queueCaller) *module {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	m := &module{devices: deviceapi.NewClient(call), access: accessapi.NewClient(call), events: newEventTracker(nil), ctx: ctx, data: t.TempDir()}
	m.events.onJobState = m.setPrinterActive
	m.events.onStreamLoss = m.markPrinterActivityUncertain
	m.events.setCoverage(true)
	return m
}

func queueListing(printing bool) deviceapi.Listing {
	listing := deviceapi.Listing{Entry: &deviceapi.File{Path: "usb", Folder: true}}
	if printing {
		listing.Items = []deviceapi.File{{Path: "usb/part.gcode", Name: "part.gcode", Size: 4}}
		listing.Total = 1
	}
	return listing
}

func stageQueueJob(t *testing.T, m *module) *uploadJob {
	t.Helper()
	job := &uploadJob{id: "q-1", deviceID: "p", principal: "user:alice", name: "part.gcode", source: ".pcl-incoming/.upload-1", size: 4}
	full := filepath.Join(m.dataDir(), "print", job.source)
	if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte("G1X1"), 0o600); err != nil {
		t.Fatal(err)
	}
	return job
}

func TestReplaceExistingDestinationBeforeTransfer(t *testing.T) {
	var command deviceapi.CommandParams
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, params any) (json.RawMessage, error) {
		switch method {
		case deviceapi.MethodFiles:
			return queueReply(deviceapi.Listing{
				Entry: &deviceapi.File{Path: "usb", Folder: true},
				Items: []deviceapi.File{{Path: "usb/part.gcode", Name: "part.gcode", Size: 4}},
				Total: 1,
			})
		case deviceapi.MethodJobs:
			return queueReply(deviceapi.Jobs{})
		case deviceapi.MethodCommand:
			command = params.(deviceapi.CommandParams)
			return queueReply(deviceapi.Result{OK: true})
		default:
			t.Fatalf("unexpected RPC %s", method)
			return nil, nil
		}
	})
	job := &uploadJob{deviceID: "p", name: "part.gcode"}
	if err := m.replaceDestination(context.Background(), job, "usb/part.gcode"); err != nil {
		t.Fatal(err)
	}
	if !job.replaceAttempted || !job.replaceSettled {
		t.Fatalf("replacement state: attempted=%v settled=%v", job.replaceAttempted, job.replaceSettled)
	}
	if command.Verb != printerDeleteFileVerb || command.ID != "p" || command.Args["path"] != "usb/part.gcode" {
		t.Fatalf("delete command = %#v", command)
	}
}

func TestDoNotReplaceFileBeingPrinted(t *testing.T) {
	var deleteCalled bool
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		switch method {
		case deviceapi.MethodFiles:
			return queueReply(deviceapi.Listing{
				Entry: &deviceapi.File{Path: "usb", Folder: true},
				Items: []deviceapi.File{{Path: "usb/part.gcode", Name: "part.gcode", Size: 4}},
				Total: 1,
			})
		case deviceapi.MethodJobs:
			return queueReply(deviceapi.Jobs{Current: &deviceapi.Job{Path: "/usb/part.gcode", DisplayName: "part.gcode"}})
		case deviceapi.MethodCommand:
			deleteCalled = true
		}
		return nil, errors.New("unexpected RPC")
	})
	job := &uploadJob{deviceID: "p", name: "part.gcode"}
	if err := m.ensureDestinationReplaceable(context.Background(), job, "usb/part.gcode"); err == nil || !strings.Contains(err.Error(), "while the printer is printing it") {
		t.Fatalf("replace check error = %v", err)
	}
	if deleteCalled {
		t.Fatal("delete command was sent for the active print")
	}
}

func TestUncertainReplacementCannotResume(t *testing.T) {
	job := &uploadJob{id: "q-1", status: "failed", replaceAttempted: true}
	if canResumeQueueJob(job) {
		t.Fatal("uncertain replacement was resumable")
	}
}

func TestUnrelatedEventsCannotReleaseDirectDispatch(t *testing.T) {
	for _, script := range []string{"print", `SDCARD_PRINT_FILE FILENAME="part.gcode"`, "M24"} {
		for _, refused := range []bool{false, true} {
			t.Run(script+"/refused="+map[bool]string{false: "false", true: "true"}[refused], func(t *testing.T) {
				var m *module
				m = queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
					switch method {
					case deviceapi.MethodGet:
						return queueReply(deviceapi.Device{ID: "p"})
					case deviceapi.MethodJobs:
						return queueReply(deviceapi.Jobs{})
					case deviceapi.MethodPrint, deviceapi.MethodCommand:
						m.events.apply(testEvent(event.TypeDeviceJobStarted, event.JobStarted{JobID: "unrelated", CommandID: "other-command", Path: "usb/other.gcode"}))
						m.events.apply(testEvent(event.TypeDeviceJobSettled, event.JobSettled{JobID: "unrelated", Outcome: event.JobFinished}))
						if _, ok := m.printerOperation("p").unresolvedGeneration(); ok {
							t.Fatal("in-flight RPC became recoverable")
						}
						if refused {
							return nil, &wirerpc.Error{Code: deviceapi.CodePrintRefused, Message: "refused"}
						}
						return nil, errors.New("command outcome unknown")
					default:
						t.Fatalf("unexpected RPC %s", method)
						return nil, nil
					}
				})
				body := `{"filename":"part.gcode"}`
				if script != "print" {
					encoded, _ := json.Marshal(map[string]string{"script": script})
					body = string(encoded)
				}
				r := httptest.NewRequest("POST", "/p/printer/print/start", strings.NewReader(body))
				r.SetPathValue("printer", "p")
				w := httptest.NewRecorder()
				if script == "print" {
					m.startPrint(w, r)
				} else {
					m.gcodeScript(w, r)
				}
				gate := m.printerOperation("p")
				_, unresolved := gate.unresolvedGeneration()
				if unresolved == refused || gate.busy() == refused {
					t.Fatalf("refused=%v: unresolved=%v busy=%v status=%d", refused, unresolved, gate.busy(), w.Code)
				}
			})
		}
	}
}

func TestPrintStartRequiresDeviceAndDestinationOnWaitAndResume(t *testing.T) {
	for _, tc := range []struct {
		name, device, path, display string
		valid                       bool
	}{
		{"exact", "p", "usb/part.gcode", "", true},
		{"FAT alias", "p", "usb/PART~1.GCO", "part.gcode", true},
		{"other printer", "other", "usb/part.gcode", "", false},
		{"other file", "p", "usb/other.gcode", "", false},
		{"missing path", "p", "", "part.gcode", false},
		{"other folder", "p", "usb/sub/PART~1.GCO", "part.gcode", false},
		{"conflicting long name", "p", "usb/part.gcode", "other.gcode", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := queueTestModule(t, nil)
			m.events.printStarted(tc.device, event.JobStarted{CommandID: "cmd", JobID: "job", Path: tc.path, DisplayName: tc.display})
			id, err := m.waitForPrintStart(context.Background(), "cmd", "p", "usb/part.gcode")
			if (err == nil) != tc.valid || (tc.valid && id != "job") {
				t.Fatalf("wait: ID=%q err=%v", id, err)
			}
			job := &uploadJob{id: "q-1", deviceID: "p", name: "part.gcode", print: true, printAttempted: true, printCommandID: "cmd"}
			// Keep the worker stopped; this test covers synchronous recovery validation.
			m.queues = map[string]*printerQueue{"p": {blocked: true, running: true, jobs: []*uploadJob{job}}}
			err = m.resumeQueue("p", "q-1")
			if (err == nil) != tc.valid {
				t.Fatalf("resume: err=%v", err)
			}
		})
	}
}

func TestQueuedChecksRunAfterDispatchWait(t *testing.T) {
	for _, printing := range []bool{false, true} {
		var revoked atomic.Bool
		var mutations atomic.Int32
		preflightDone := make(chan struct{})
		var preflightPassed bool
		m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, params any) (json.RawMessage, error) {
			switch method {
			case accessapi.MethodCheck:
				check := params.(accessapi.CheckParams)
				if !preflightPassed && check.Subject != "" && check.Action == queueActionReadStorage {
					preflightPassed = true
					close(preflightDone)
					return queueReply(accessapi.Decision{Allowed: true})
				}
				return queueReply(accessapi.Decision{Allowed: !revoked.Load()})
			case deviceapi.MethodFiles:
				return queueReply(queueListing(printing))
			case deviceapi.MethodJobs:
				return queueReply(deviceapi.Jobs{})
			case deviceapi.MethodSend, deviceapi.MethodPrint:
				mutations.Add(1)
				return nil, errors.New("unexpected mutation")
			default:
				t.Fatalf("unexpected RPC %s", method)
				return nil, nil
			}
		})
		job := stageQueueJob(t, m)
		job.print, job.landed = printing, printing
		coverage, _ := m.events.waitCoverage(m.ctx)
		release, _ := m.events.beginDispatch(coverage)
		done := make(chan error, 1)
		go func() { done <- m.processUploadJob(job) }()
		select {
		case <-preflightDone:
		case <-time.After(time.Second):
			release()
			t.Fatal("worker did not pass preflight authorization")
		}
		revoked.Store(true)
		release()
		select {
		case err := <-done:
			if !errors.Is(err, errQueuePermission) || mutations.Load() != 0 {
				t.Fatalf("printing=%v: err=%v mutations=%d", printing, err, mutations.Load())
			}
		case <-time.After(time.Second):
			t.Fatal("worker did not reject revoked access")
		}
	}
}

func TestJobEventDuringFinalAuthorizationStopsQueuedDispatch(t *testing.T) {
	for _, printing := range []bool{false, true} {
		var m *module
		m = queueTestModule(t, func(_ context.Context, method wirerpc.Method, params any) (json.RawMessage, error) {
			switch method {
			case accessapi.MethodCheck:
				check := params.(accessapi.CheckParams)
				if check.Subject != "" && check.Action == queueActionReadStorage {
					// Use the real callback path, not a direct gate update.
					m.events.apply(testEvent(event.TypeDeviceJobStarted, event.JobStarted{JobID: "external", Path: "usb/other.gcode"}))
				}
				return queueReply(accessapi.Decision{Allowed: true})
			case deviceapi.MethodFiles:
				return queueReply(queueListing(printing))
			case deviceapi.MethodJobs:
				return queueReply(deviceapi.Jobs{})
			default:
				t.Fatalf("unexpected mutation/RPC %s", method)
				return nil, nil
			}
		})
		job := &uploadJob{deviceID: "p", principal: "user:alice", size: 4}
		coverage, _ := m.events.waitCoverage(m.ctx)
		release, err := m.prepareQueuedDispatch(m.ctx, job, coverage, "usb/part.gcode", printing)
		if release != nil {
			release()
		}
		if printing && err == nil {
			t.Fatal("authorized print dispatch using stale idle state")
		}
		if !printing && err != nil {
			t.Fatalf("transfer dispatch was blocked by an active print: %v", err)
		}
	}
}

func TestQueuedDefiniteRefusalVersusAmbiguousOutcome(t *testing.T) {
	for _, printing := range []bool{false, true} {
		for _, definite := range []bool{false, true} {
			m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
				switch method {
				case accessapi.MethodCheck:
					return queueReply(accessapi.Decision{Allowed: true})
				case deviceapi.MethodFiles:
					return queueReply(queueListing(printing))
				case deviceapi.MethodJobs:
					return queueReply(deviceapi.Jobs{})
				case deviceapi.MethodSend, deviceapi.MethodPrint:
					if definite {
						return nil, &wirerpc.Error{Code: deviceapi.CodeBusy, Message: "busy before dispatch"}
					}
					return nil, errors.New("transport lost after dispatch")
				default:
					t.Fatalf("unexpected RPC %s", method)
					return nil, nil
				}
			})
			job := stageQueueJob(t, m)
			job.print, job.landed = printing, printing
			if err := m.processUploadJob(job); err == nil {
				t.Fatal("failure was ignored")
			}
			attempted := job.attempted
			if printing {
				attempted = job.printAttempted
			}
			if attempted == definite {
				t.Fatalf("printing=%v definite=%v: attempted=%v", printing, definite, attempted)
			}
			if _, err := os.Stat(filepath.Join(m.dataDir(), "print", job.source)); err != nil {
				t.Fatalf("staged source lost: %v", err)
			}
		}
	}
}

func TestHandoffJobDoesNotStartDirectPrint(t *testing.T) {
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		if method == accessapi.MethodCheck {
			return queueReply(accessapi.Decision{Allowed: true})
		}
		return nil, errors.New("handoff job made an unexpected printer call: " + string(method))
	})
	job := stageQueueJob(t, m)
	job.print = true
	job.landed = true
	job.handoff = true
	if err := m.processUploadJob(job); err != nil {
		t.Fatal(err)
	}
}

func TestResumeDoesNotPrintAReusedLandedPath(t *testing.T) {
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		if method == accessapi.MethodCheck {
			return queueReply(accessapi.Decision{Allowed: true})
		}
		t.Fatalf("must not reuse a saved path via RPC %s", method)
		return nil, nil
	})
	job := stageQueueJob(t, m)
	job.print, job.landed, job.attempted, job.transferSettled = true, true, true, true
	job.transferID, job.landedPath, job.retry = "transfer", "usb/part.gcode", true
	m.queues = map[string]*printerQueue{"p": {blocked: true, jobs: []*uploadJob{job}}}
	if err := m.resumeQueue("p", job.id); err == nil {
		t.Fatal("resume accepted an unverifiable landed file")
	}
	if err := m.processUploadJob(job); err == nil {
		t.Fatal("worker accepted an unverifiable landed file")
	}
}

func TestDiscardAmbiguousStartFencesTailUntilRecovery(t *testing.T) {
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		if method == deviceapi.MethodJobs {
			return queueReply(deviceapi.Jobs{})
		}
		t.Fatalf("discard/recovery dispatched an unexpected RPC %s", method)
		return nil, nil
	})
	job := stageQueueJob(t, m)
	job.printAttempted = true
	tail := &uploadJob{id: "q-2", deviceID: "p", size: 4}
	m.queues = map[string]*printerQueue{"p": {blocked: true, bytes: 8, jobs: []*uploadJob{job, tail}}}
	if err := m.discardQueue("p", job.id); err != nil {
		t.Fatal(err)
	}
	snapshot := m.queueSnapshot("p")
	if !snapshot.Blocked || !snapshot.RecoveryRequired || len(snapshot.Jobs) != 1 {
		t.Fatalf("discard released the tail: %#v", snapshot)
	}
	// An unrelated full print must not erase the discarded dispatch's fence.
	m.events.apply(testEvent(event.TypeDeviceJobStarted, event.JobStarted{JobID: "unrelated"}))
	m.events.apply(testEvent(event.TypeDeviceJobSettled, event.JobSettled{JobID: "unrelated", Outcome: event.JobFinished}))
	if _, ok := m.printerOperation("p").unresolvedGeneration(); !ok {
		t.Fatal("unrelated print erased quarantine")
	}
	if err := m.resumeQueue("p", tail.id); err == nil {
		t.Fatal("resume bypassed required printer recovery")
	}
	if err := m.recoverDirectStart(m.ctx, "p"); err != nil {
		t.Fatal(err)
	}
	snapshot = m.queueSnapshot("p")
	if snapshot.RecoveryRequired || !snapshot.Blocked {
		t.Fatalf("recovery must leave the tail for explicit resume: %#v", snapshot)
	}
}

func TestResyncDuringFinalAuthorizationPreventsMutation(t *testing.T) {
	for _, printing := range []bool{false, true} {
		for _, withJob := range []bool{false, true} {
			t.Run(map[bool]string{false: "send", true: "print"}[printing]+"/job="+map[bool]string{false: "false", true: "true"}[withJob], func(t *testing.T) {
				authorizing := make(chan struct{})
				allowAuthorization := make(chan struct{})
				var checks, mutations atomic.Int32
				m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, params any) (json.RawMessage, error) {
					switch method {
					case accessapi.MethodCheck:
						check := params.(accessapi.CheckParams)
						if check.Subject != "" && check.Action == queueActionReadStorage && checks.Add(1) == 2 {
							close(authorizing)
							<-allowAuthorization
						}
						return queueReply(accessapi.Decision{Allowed: true})
					case deviceapi.MethodJobs:
						return queueReply(deviceapi.Jobs{})
					case deviceapi.MethodFiles:
						return queueReply(queueListing(printing))
					case deviceapi.MethodSend, deviceapi.MethodPrint:
						mutations.Add(1)
						return nil, errors.New("unexpected mutation after resync")
					default:
						return nil, errors.New("unexpected RPC: " + string(method))
					}
				})
				job := stageQueueJob(t, m)
				job.print, job.landed = printing, printing
				coverageID, _ := m.events.waitCoverage(m.ctx)
				invalidated := make(chan struct{})
				m.events.onStreamLoss = func() {
					m.markPrinterActivityUncertain()
					close(invalidated)
				}
				done := make(chan error, 1)
				go func() { done <- m.processUploadJob(job) }()
				authReleased := false
				defer func() {
					if !authReleased {
						close(allowAuthorization)
					}
				}()
				select {
				case <-authorizing:
				case <-time.After(time.Second):
					t.Fatal("worker did not reach final authorization")
				}
				window := busapi.Window{Resync: true, Cursor: "resynced"}
				if withJob {
					window.Events = []json.RawMessage{testEvent(event.TypeDeviceJobStarted, event.JobStarted{JobID: "external", Path: "usb/other.gcode"})}
				}
				windowDone := make(chan error, 1)
				// Exercise the exact window callback passed to busapi.Subscribe, including restoration.
				go func() { windowDone <- m.events.applyWindow(window) }()
				select {
				case <-invalidated:
				case <-time.After(time.Second):
					t.Fatal("resync invalidation waited for final authorization")
				}
				close(allowAuthorization)
				authReleased = true
				select {
				case err := <-done:
					if err == nil || mutations.Load() != 0 || job.attempted || job.printAttempted {
						t.Fatalf("resync allowed mutation: err=%v RPCs=%d transfer=%v print=%v", err, mutations.Load(), job.attempted, job.printAttempted)
					}
				case <-time.After(time.Second):
					t.Fatal("worker did not reject invalidated checks")
				}
				select {
				case err := <-windowDone:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("resync callback did not finish after dispatch rejection")
				}
				if m.events.coverageCurrent(coverageID) || !m.events.coverageCurrent(0) {
					t.Fatal("restored resync did not replace the invalidated epoch")
				}
			})
		}
	}
}

func TestResyncAfterFinalChecksRejectsTransferRegistration(t *testing.T) {
	var mutations atomic.Int32
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		switch method {
		case accessapi.MethodCheck:
			return queueReply(accessapi.Decision{Allowed: true})
		case deviceapi.MethodJobs:
			return queueReply(deviceapi.Jobs{})
		case deviceapi.MethodFiles:
			return queueReply(queueListing(false))
		case deviceapi.MethodSend:
			mutations.Add(1)
			return nil, errors.New("unexpected send after resync")
		default:
			return nil, errors.New("unexpected RPC: " + string(method))
		}
	})
	job := stageQueueJob(t, m)
	coverageID, err := m.events.waitCoverage(m.ctx)
	if err != nil {
		t.Fatal(err)
	}
	release, err := m.prepareQueuedDispatch(m.ctx, job, coverageID, "usb/part.gcode", false)
	if err != nil {
		t.Fatal(err)
	}
	held := true
	defer func() {
		if held {
			release()
		}
	}()

	// Deliver loss after final checks but before registration, and wait until failPending has swept.
	swept := make(chan struct{})
	m.events.onJobState = func(deviceID, jobID string, active bool) {
		m.setPrinterActive(deviceID, jobID, active)
		close(swept)
	}
	windowDone := make(chan error, 1)
	go func() {
		windowDone <- m.events.applyWindow(busapi.Window{
			Resync: true,
			Events: []json.RawMessage{testEvent(event.TypeDeviceJobSettled, event.JobSettled{JobID: "unrelated", Outcome: event.JobFinished})},
		})
	}()
	select {
	case <-swept:
	case <-time.After(time.Second):
		t.Fatal("resync did not sweep pending waiters while dispatch was held")
	}
	waiter, err := m.newTransferWaiter(coverageID)
	if waiter != nil || !errors.Is(err, errEventStreamInterrupted) {
		t.Fatalf("stale registration: waiter=%v err=%v", waiter, err)
	}
	m.events.mu.Lock()
	pending := len(m.events.transfers)
	m.events.mu.Unlock()
	if pending != 0 || job.attempted || mutations.Load() != 0 {
		t.Fatalf("stale registration reached dispatch: pending=%d attempted=%v sends=%d", pending, job.attempted, mutations.Load())
	}

	release()
	held = false
	select {
	case err := <-windowDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("resync did not finish after dispatch release")
	}
	if waiter, err := m.newTransferWaiter(coverageID); waiter != nil || !errors.Is(err, errEventStreamInterrupted) {
		t.Fatalf("old epoch registered after restoration: waiter=%v err=%v", waiter, err)
	}
	freshCoverage, err := m.events.waitCoverage(m.ctx)
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := m.newTransferWaiter(freshCoverage)
	if err != nil {
		t.Fatal(err)
	}
	fresh.cancel()
}

func TestResyncAfterTransferRegistrationInterruptsWaiter(t *testing.T) {
	m := queueTestModule(t, nil)
	coverageID, err := m.events.waitCoverage(m.ctx)
	if err != nil {
		t.Fatal(err)
	}
	waiter, err := m.newTransferWaiter(coverageID)
	if err != nil {
		t.Fatal(err)
	}
	defer waiter.cancel()
	if err := m.events.applyWindow(busapi.Window{Resync: true}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(m.ctx, time.Second)
	defer cancel()
	if err := m.waitForTransfer(ctx, waiter, "accepted-transfer"); !errors.Is(err, errEventStreamInterrupted) {
		t.Fatalf("registered waiter missed resync: %v", err)
	}
}

func TestTransferRecoveryRetainsSettlementWithoutCoverage(t *testing.T) {
	m := queueTestModule(t, nil)
	m.events.transferEnded(event.TransferSettled{TransferID: "known-transfer", State: event.TransferDone})
	m.events.setCoverage(false)
	// Recovery may consume authoritative evidence for an already-issued transfer while offline.
	waiter, err := m.newTransferWaiter(0)
	if err != nil {
		t.Fatal(err)
	}
	defer waiter.cancel()
	ctx, cancel := context.WithTimeout(m.ctx, time.Second)
	defer cancel()
	if err := m.waitForTransfer(ctx, waiter, "known-transfer"); err != nil {
		t.Fatal(err)
	}
	m.events.transferEnded(event.TransferSettled{TransferID: "cancelled-transfer", State: event.TransferCancelled, Reason: "caller stopped the transfer"})
	cancelled, err := m.newTransferWaiter(0)
	if err != nil {
		t.Fatal(err)
	}
	defer cancelled.cancel()
	err = m.waitForTransfer(ctx, cancelled, "cancelled-transfer")
	if err == nil || !transferWasSettled(err) {
		t.Fatalf("cancelled transfer was treated as ambiguous: %v", err)
	}
}

func TestSettledFailedTransferDoesNotFenceTail(t *testing.T) {
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		if method == accessapi.MethodCheck {
			return queueReply(accessapi.Decision{Allowed: true})
		}
		return nil, errors.New("unexpected RPC during settled-transfer discard: " + string(method))
	})
	head := stageQueueJob(t, m)
	head.status = "failed"
	head.attempted = true
	head.transferID = "cancelled-transfer"
	head.transferSettled = true
	tail := &uploadJob{id: "q-2", deviceID: "p", name: "tail.gcode", source: ".pcl-incoming/.tail", size: 4, principal: "user:alice", landed: true}
	tailPath := filepath.Join(m.dataDir(), "print", tail.source)
	if err := os.MkdirAll(filepath.Dir(tailPath), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tailPath, []byte("G1X1"), 0o600); err != nil {
		t.Fatal(err)
	}
	m.queues = map[string]*printerQueue{"p": {blocked: true, bytes: 8, jobs: []*uploadJob{head, tail}}}

	if err := m.discardQueue("p", head.id); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		snapshot := m.queueSnapshot("p")
		if !snapshot.RecoveryRequired && !snapshot.Blocked {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("settled failed transfer fenced tail: %#v", m.queueSnapshot("p"))
}

func TestPrepareQueuedDispatchRetriesOwnershipChange(t *testing.T) {
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		switch method {
		case accessapi.MethodCheck:
			return queueReply(accessapi.Decision{Allowed: true})
		case deviceapi.MethodFiles:
			return queueReply(queueListing(true))
		case deviceapi.MethodJobs:
			return queueReply(deviceapi.Jobs{})
		default:
			return nil, errors.New("unexpected RPC during dispatch retry: " + string(method))
		}
	})
	gate := m.printerOperation("p")
	gate.setActive("external")
	go func() {
		time.Sleep(10 * time.Millisecond)
		gate.finishActive("external")
	}()

	ctx, cancel := context.WithTimeout(m.ctx, time.Second)
	defer cancel()
	release, _, err := m.prepareQueuedDispatchRetry(ctx, &uploadJob{deviceID: "p", principal: "user:alice", name: "part.gcode", size: 4}, "usb/part.gcode", true)
	if err != nil {
		t.Fatal(err)
	}
	release()
}

func TestRepeatedDiscardKeepsTailBlockedAfterRecovery(t *testing.T) {
	var workerCalls atomic.Int32
	m := queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		if method == deviceapi.MethodJobs {
			return queueReply(deviceapi.Jobs{})
		}
		workerCalls.Add(1)
		return nil, errors.New("tail must not run without explicit resume")
	})
	head := stageQueueJob(t, m)
	head.printAttempted = true
	middle := &uploadJob{id: "q-2", deviceID: "p", size: 4, source: ".pcl-incoming/.upload-2"}
	tail := &uploadJob{id: "q-3", deviceID: "p", size: 4, source: ".pcl-incoming/.upload-3"}
	m.queues = map[string]*printerQueue{"p": {blocked: true, bytes: 12, jobs: []*uploadJob{head, middle, tail}}}
	if err := m.discardQueue("p", head.id); err != nil {
		t.Fatal(err)
	}
	if err := m.discardQueue("p", middle.id); err != nil {
		t.Fatal(err)
	}
	m.queueMu.Lock()
	running := m.queues["p"].running
	m.queueMu.Unlock()
	snapshot := m.queueSnapshot("p")
	if running || workerCalls.Load() != 0 || !snapshot.Blocked || !snapshot.RecoveryRequired || len(snapshot.Jobs) != 1 || snapshot.Jobs[0].ID != tail.id {
		t.Fatalf("second discard released the retained fence: running=%v RPCs=%d snapshot=%#v", running, workerCalls.Load(), snapshot)
	}
	if err := m.recoverDirectStart(m.ctx, "p"); err != nil {
		t.Fatal(err)
	}
	snapshot = m.queueSnapshot("p")
	if workerCalls.Load() != 0 || snapshot.RecoveryRequired || !snapshot.Blocked {
		t.Fatalf("recovery implicitly resumed the tail: RPCs=%d snapshot=%#v", workerCalls.Load(), snapshot)
	}
}

func TestResumeSerializesFenceCheckWithDiscard(t *testing.T) {
	m := queueTestModule(t, nil)
	head := &uploadJob{id: "q-1", deviceID: "p", printAttempted: true}
	tail := &uploadJob{id: "q-2", deviceID: "p"}
	m.queues = map[string]*printerQueue{"p": {blocked: true, running: true, jobs: []*uploadJob{head, tail}}}
	gate := m.printerOperation("p")
	gate.admission.Lock()
	m.queueMu.Lock()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		done <- m.resumeQueue("p", tail.id)
	}()
	<-started
	// Establish the same fence/head transition as discard while admission is still held.
	gate.quarantine()
	m.queues["p"].jobs = []*uploadJob{tail}
	m.queueMu.Unlock()
	select {
	case err := <-done:
		gate.admission.Unlock()
		t.Fatalf("resume sampled the fence outside admission: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	gate.admission.Unlock()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("concurrent resume missed the newly established fence")
		}
	case <-time.After(time.Second):
		t.Fatal("resume did not finish after admission was released")
	}
	if snapshot := m.queueSnapshot("p"); !snapshot.Blocked || !snapshot.RecoveryRequired {
		t.Fatalf("concurrent resume released the tail: %#v", snapshot)
	}
}

type failingQueueOpener struct {
	entered chan struct{}
	unblock chan struct{}
}

func (o failingQueueOpener) Open() (*wirerpc.Stream, error) {
	close(o.entered)
	<-o.unblock
	return nil, errors.New("subscription denied")
}

func TestCoverageIsNotAdvertisedBeforeStreamOpen(t *testing.T) {
	opener := failingQueueOpener{entered: make(chan struct{}), unblock: make(chan struct{})}
	tracker := newEventTracker(opener)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { tracker.run(ctx); close(done) }()
	<-opener.entered
	if tracker.coverageCurrent(0) {
		t.Error("blocked stream open advertised coverage")
	}
	cancel()
	close(opener.unblock)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("subscription worker did not stop")
	}
	if tracker.coverageCurrent(0) {
		t.Fatal("failed stream open advertised coverage")
	}
}

func TestExplicitlyCancelledTransferIsDiscardedAutomatically(t *testing.T) {
	var m *module
	m = queueTestModule(t, func(_ context.Context, method wirerpc.Method, _ any) (json.RawMessage, error) {
		switch method {
		case accessapi.MethodCheck:
			return queueReply(accessapi.Decision{Allowed: true})
		case deviceapi.MethodFiles:
			return queueReply(queueListing(false))
		case deviceapi.MethodJobs:
			return queueReply(deviceapi.Jobs{})
		case deviceapi.MethodSend:
			m.events.apply(testEvent(event.TypeDeviceTransferSettled, event.TransferSettled{
				TransferID: "t-1", State: event.TransferCancelled, Reason: "a caller stopped the transfer",
			}))
			return queueReply(deviceapi.Sent{TransferID: "t-1", Path: "usb/part.gcode"})
		default:
			t.Fatalf("unexpected RPC %s", method)
			return nil, nil
		}
	})
	job := stageQueueJob(t, m)
	job.print = false
	queue := &printerQueue{jobs: []*uploadJob{job}, bytes: job.size, running: true}
	done := make(chan struct{})
	go func() {
		m.runUploadQueue("p", queue)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancelled upload worker did not stop")
	}
	if len(queue.jobs) != 0 || queue.bytes != 0 || queue.blocked || queue.running {
		t.Fatalf("queue after explicit cancel: jobs=%#v bytes=%d blocked=%v running=%v", queue.jobs, queue.bytes, queue.blocked, queue.running)
	}
	if _, err := os.Stat(filepath.Join(m.dataDir(), "print", job.source)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staged source cleanup: err=%v", err)
	}
}
