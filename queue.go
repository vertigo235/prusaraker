package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prusa3d/prusa-connect/sdk/accessapi"
	"github.com/prusa3d/prusa-connect/sdk/busapi"
	"github.com/prusa3d/prusa-connect/sdk/deviceapi"
	"github.com/prusa3d/prusa-connect/sdk/event"
	"github.com/prusa3d/prusa-connect/sdk/wirerpc"
)

const (
	maxQueuedJobs         = 16
	maxQueuedBytes        = 4 << 30
	accessCheckTimeout    = 30 * time.Second
	rpcTimeout            = 30 * time.Second
	transferTimeout       = 2 * time.Hour
	printTimeout          = 24 * time.Hour
	landingConfirmTimeout = 2 * time.Minute
	landingRetryDelay     = 2 * time.Second
	printStartTimeout     = 30 * time.Second
	settlementRetryDelay  = 500 * time.Millisecond
	settlementPollDelay   = 5 * time.Second
	recoveryCheckDelay    = 2 * time.Second
	maxFileListingPage    = deviceapi.MaxPageLimit
	printerDeleteFileVerb = "core.command.delete_file"
)

var (
	errEventStreamInterrupted = errors.New("event stream interrupted; operation outcome remains unknown")
	errDispatchStateChanged   = errors.New("printer ownership or event coverage changed before dispatch")
	errPrinterActive          = errors.New("printer is already printing; inspect it, then resume this queue job")
	errPrintStartInFlight     = errors.New("printer has a print start in flight; inspect it, then resume this queue job")
	errQueueRecoveryRequired  = errors.New("operator recovery is required before dispatching another operation")
	errQueueFull              = errors.New("prusaraker: printer upload queue is full")
	errQueueBlocked           = errors.New("prusaraker: printer upload queue is blocked after a failed job")
	errQueuePermission        = errors.New("prusaraker: the caller is not allowed to queue this upload")
	errQueueAccessUnavailable = errors.New("prusaraker: authorization service is unavailable")
	errQueueDestinationQueued = errors.New("prusaraker: destination is already in this printer's upload queue; wait for it or discard it before uploading a replacement")
)

const (
	queueActionOperate     = "operate"
	queueActionReadStorage = "read_storage"
	queueObjectDevice      = "device"
	queueObjectResource    = "resource_kind"
	queueObjectStorage     = "storage"
)

type uploadJob struct {
	id               string
	deviceID         string
	principal        string
	name             string
	source           string
	size             int64
	print            bool
	handoff          bool
	status           string
	err              string
	landed           bool
	attempted        bool
	transferID       string
	transferSettled  bool
	printAttempted   bool
	replaceAttempted bool
	replaceSettled   bool
	printCommandID   string
	printID          string
	printOutcome     string
	printSettled     bool
	landedPath       string
	retry            bool
}

type printerQueue struct {
	jobs  []*uploadJob
	bytes int64

	running bool
	blocked bool
}

type printerGate struct {
	operation         chan struct{}
	admission         sync.Mutex
	stateMu           sync.Mutex
	starting          bool
	inFlight          bool
	dispatchAttempted bool
	generation        uint64
	active            bool
	activeJobID       string
	uncertain         bool
	revision          uint64
	finished          map[string]struct{}
}

func (g *printerGate) lock() {
	<-g.operation
}

func (g *printerGate) lockContext(ctx context.Context) error {
	select {
	case <-g.operation:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *printerGate) unlock() {
	g.operation <- struct{}{}
}

func (g *printerGate) clearStarting(generation uint64) {
	g.stateMu.Lock()
	if g.starting && g.generation == generation && !g.inFlight {
		g.starting = false
		g.dispatchAttempted = false
	}
	g.stateMu.Unlock()
}

func (g *printerGate) clearDispatch(generation uint64) {
	g.stateMu.Lock()
	if g.generation == generation {
		g.inFlight = false
		g.starting = false
		g.dispatchAttempted = false
	}
	g.stateMu.Unlock()
}

func (g *printerGate) beginDispatch(generation uint64) bool {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	if !g.starting || g.generation != generation || g.inFlight || g.active {
		return false
	}
	g.inFlight = true
	g.dispatchAttempted = true
	return true
}

func (g *printerGate) finishDispatch(generation uint64) {
	g.stateMu.Lock()
	if g.generation == generation {
		g.inFlight = false
	}
	g.stateMu.Unlock()
}

func (g *printerGate) revisionNow() uint64 {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	return g.revision
}

func (g *printerGate) setActive(jobID string) {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	if jobID != "" {
		if _, done := g.finished[jobID]; done {
			return
		}
	}
	g.active = true
	g.activeJobID = jobID
	g.uncertain = false
	g.revision++
}

func (g *printerGate) observeActiveAt(jobID string, expectedRevision uint64) bool {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	if g.revision != expectedRevision {
		return false
	}
	if jobID != "" {
		if _, done := g.finished[jobID]; done {
			return false
		}
	}
	if !g.active {
		g.active = true
		g.activeJobID = jobID
		g.uncertain = false
		g.revision++
	} else if g.activeJobID == jobID {
		g.uncertain = false
	}
	return true
}

func (g *printerGate) finishActive(jobID string) {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	if jobID == "" {
		return
	}
	g.finished[jobID] = struct{}{}
	if g.active && g.activeJobID == jobID {
		g.active = false
		g.activeJobID = ""
		g.revision++
		g.uncertain = false
	}
}

func (g *printerGate) markUncertain() {
	g.stateMu.Lock()
	if g.active && !g.uncertain {
		g.uncertain = true
		g.revision++
	}
	g.stateMu.Unlock()
}

func (g *printerGate) reconcileIdle(revision uint64) {
	g.stateMu.Lock()
	if g.uncertain && g.revision == revision {
		g.active = false
		g.activeJobID = ""
		g.uncertain = false
		g.revision++
	}
	g.stateMu.Unlock()
}

func (g *printerGate) reconcileIdleAndReserve(revision uint64) (uint64, bool) {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	if g.revision != revision {
		return 0, false
	}
	if g.uncertain {
		g.active = false
		g.activeJobID = ""
		g.uncertain = false
		g.revision++
	}
	if g.starting || g.inFlight || g.active {
		return 0, false
	}
	g.generation++
	g.starting = true
	g.dispatchAttempted = false
	return g.generation, true
}

func (g *printerGate) busy() bool {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	return g.starting || g.inFlight || g.active
}

func (g *printerGate) startingNow() bool {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	return g.starting
}

func (g *printerGate) unresolvedGeneration() (uint64, bool) {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	return g.generation, g.starting && g.dispatchAttempted && !g.inFlight
}

func (g *printerGate) clearUnresolvedStart(generation, revision uint64) bool {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	if !g.starting || !g.dispatchAttempted || g.inFlight || g.generation != generation || g.revision != revision {
		return false
	}
	g.starting = false
	g.dispatchAttempted = false
	g.active = false
	g.activeJobID = ""
	g.uncertain = false
	g.revision++
	g.generation++
	return true
}

func (g *printerGate) quarantine() {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	if !g.starting {
		g.generation++
		g.starting = true
		g.dispatchAttempted = true
	}
}

func (g *printerGate) idleAt(revision uint64) bool {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	return g.revision == revision && !g.starting && !g.inFlight && !g.active
}

func (g *printerGate) transferAllowedAt(revision uint64) bool {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	return g.revision == revision && !g.starting && !g.inFlight
}

func (g *printerGate) activeNow() bool {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	return g.active
}

func (g *printerGate) ownsReservation(generation uint64) bool {
	g.stateMu.Lock()
	defer g.stateMu.Unlock()
	return g.starting && g.generation == generation
}

type eventTracker struct {
	bus          busapi.Opener
	onJobState   func(deviceID, jobID string, active bool)
	onStreamLoss func()

	mu               sync.Mutex
	dispatchMu       sync.Mutex
	cursor           string
	covered          bool
	coverageID       uint64
	coverage         chan struct{}
	transfers        map[*transferWaiter]struct{}
	transferSettled  map[string]transferOutcome
	printStarts      map[*printStartWaiter]struct{}
	startedByCommand map[string]printStartResult
	printSettled     map[string]string
	printSettlements map[string]chan printSettlement
}

type transferWaiter struct {
	tracker *eventTracker
	id      string
	result  chan transferOutcome
	done    bool
}

type printStartResult struct {
	jobID       string
	deviceID    string
	path        string
	displayName string
	interrupted bool
}

func (r printStartResult) validate(deviceID, target string) error {
	if r.interrupted {
		return errEventStreamInterrupted
	}
	if r.jobID == "" || r.deviceID != deviceID || !sameJobDestination(&deviceapi.Job{Path: r.path, DisplayName: r.displayName}, target) {
		return errors.New("print start identity or destination does not match; inspect the printer before recovery")
	}
	return nil
}

type printStartWaiter struct {
	tracker   *eventTracker
	commandID string
	result    chan printStartResult
	done      bool
}

func newEventTracker(bus busapi.Opener) *eventTracker {
	return &eventTracker{
		bus:              bus,
		coverage:         make(chan struct{}),
		transfers:        make(map[*transferWaiter]struct{}),
		transferSettled:  make(map[string]transferOutcome),
		printStarts:      make(map[*printStartWaiter]struct{}),
		startedByCommand: make(map[string]printStartResult),
		printSettled:     make(map[string]string),
		printSettlements: make(map[string]chan printSettlement),
	}
}

func (t *eventTracker) run(ctx context.Context) {
	for ctx.Err() == nil {
		t.mu.Lock()
		resume := t.cursor
		t.mu.Unlock()
		_ = busapi.Subscribe(ctx, t, busapi.SubscribeParams{
			Resume: resume,
			Types: []string{
				event.TypeDeviceTransferSettled,
				event.TypeDeviceJobStarted,
				event.TypeDeviceJobSettled,
			},
		}, t.applyWindow)
		t.setCoverage(false)
		if ctx.Err() != nil {
			return
		}
		t.failPending()
		timer := time.NewTimer(time.Second)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
	}
}

func (t *eventTracker) applyWindow(window busapi.Window) error {
	if window.Resync {
		t.setCoverage(false)
		t.failPending()
	}
	for _, raw := range window.Events {
		t.apply(raw)
	}
	t.mu.Lock()
	if window.Cursor != "" {
		t.cursor = window.Cursor
	}
	t.mu.Unlock()
	if window.Resync {
		t.setCoverage(true)
	}
	return nil
}

func (t *eventTracker) Open() (*wirerpc.Stream, error) {
	stream, err := t.bus.Open()
	if err == nil {
		// shortcut: local stream-open is not host acceptance; upgrade when the SDK exposes a subscription acknowledgement.
		t.setCoverage(true)
	}
	return stream, err
}

func (t *eventTracker) setCoverage(covered bool) {
	// Loss must invalidate in-progress checks immediately; only restoration waits for dispatch.
	if covered {
		t.dispatchMu.Lock()
		defer t.dispatchMu.Unlock()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if covered {
		if !t.covered {
			t.covered = true
			t.coverageID++
			close(t.coverage)
		}
		return
	}
	if t.covered {
		t.covered = false
		t.coverageID++
		t.coverage = make(chan struct{})
	}
}

func (t *eventTracker) waitCoverage(ctx context.Context) (uint64, error) {
	for {
		t.mu.Lock()
		if t.covered {
			id := t.coverageID
			t.mu.Unlock()
			return id, nil
		}
		coverage := t.coverage
		t.mu.Unlock()
		select {
		case <-coverage:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func (t *eventTracker) coverageCurrent(id uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.covered && (id == 0 || t.coverageID == id)
}

func (t *eventTracker) beginDispatch(id uint64) (func(), bool) {
	t.dispatchMu.Lock()
	if !t.coverageCurrent(id) {
		t.dispatchMu.Unlock()
		return nil, false
	}
	return t.dispatchMu.Unlock, true
}

func (t *eventTracker) failPending() {
	if t.onStreamLoss != nil {
		t.onStreamLoss()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for waiter := range t.transfers {
		waiter.finishLocked(transferOutcome{err: errEventStreamInterrupted})
	}
	for waiter := range t.printStarts {
		waiter.interruptLocked()
	}
	for jobID, result := range t.printSettlements {
		delete(t.printSettlements, jobID)
		result <- printSettlement{interrupted: true}
	}
}

func (t *eventTracker) apply(raw json.RawMessage) {
	var envelope event.Envelope
	if json.Unmarshal(raw, &envelope) != nil {
		return
	}
	deviceID := ""
	if origin, err := event.ParseOrigin(envelope.Subject); err == nil && origin.Kind() == event.KindDevice {
		deviceID = origin.ID()
	}
	switch envelope.Type {
	case event.TypeDeviceTransferSettled:
		var settled event.TransferSettled
		if json.Unmarshal(envelope.Data, &settled) == nil {
			t.transferEnded(settled)
		}
	case event.TypeDeviceJobStarted:
		var started event.JobStarted
		if json.Unmarshal(envelope.Data, &started) == nil && t.onJobState != nil && deviceID != "" {
			t.onJobState(deviceID, started.JobID, true)
		}
		if json.Unmarshal(envelope.Data, &started) == nil && started.CommandID != "" {
			t.printStarted(deviceID, started)
		}
	case event.TypeDeviceJobSettled:
		var settled event.JobSettled
		if json.Unmarshal(envelope.Data, &settled) == nil && t.onJobState != nil && deviceID != "" {
			t.onJobState(deviceID, settled.JobID, false)
		}
		if json.Unmarshal(envelope.Data, &settled) == nil {
			t.printEnded(settled)
		}
	}
}

func (t *eventTracker) registerTransfer(coverageID uint64) (*transferWaiter, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	// Recovery uses epoch zero only to observe an existing transfer, never to dispatch.
	if coverageID != 0 && (!t.covered || t.coverageID != coverageID) {
		return nil, errEventStreamInterrupted
	}
	w := &transferWaiter{tracker: t, result: make(chan transferOutcome, 1)}
	t.transfers[w] = struct{}{}
	return w, nil
}

func (w *transferWaiter) bind(id string) {
	w.tracker.mu.Lock()
	defer w.tracker.mu.Unlock()
	if w.done {
		return
	}
	w.id = id
	if result, ok := w.tracker.transferSettled[id]; ok {
		w.finishLocked(result)
	}
}

func (w *transferWaiter) finishLocked(result transferOutcome) {
	if w.done {
		return
	}
	w.done = true
	delete(w.tracker.transfers, w)
	w.result <- result
}

func (w *transferWaiter) cancel() {
	w.tracker.mu.Lock()
	defer w.tracker.mu.Unlock()
	if !w.done {
		w.done = true
		delete(w.tracker.transfers, w)
	}
}

func (t *eventTracker) transferEnded(settled event.TransferSettled) {
	t.mu.Lock()
	defer t.mu.Unlock()
	result := transferOutcome{state: settled.State, reason: settled.Reason}
	// Keep settlement evidence for an unbound waiter until it can bind the
	// authoritative transfer ID; a bounded cache could evict it during a slow RPC.
	t.transferSettled[settled.TransferID] = result
	for waiter := range t.transfers {
		if waiter.id == settled.TransferID {
			waiter.finishLocked(result)
		}
	}
}

func (t *eventTracker) startedForCommand(commandID, deviceID, target string) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	result, ok := t.startedByCommand[commandID]
	if !ok {
		return "", nil
	}
	if err := result.validate(deviceID, target); err != nil {
		return "", err
	}
	return result.jobID, nil
}

func (t *eventTracker) settledPrint(jobID string) (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	outcome, ok := t.printSettled[jobID]
	return outcome, ok
}

func (t *eventTracker) registerPrintStart(commandID string) *printStartWaiter {
	w := &printStartWaiter{tracker: t, commandID: commandID, result: make(chan printStartResult, 1)}
	t.mu.Lock()
	defer t.mu.Unlock()
	if result, ok := t.startedByCommand[commandID]; ok {
		w.done = true
		w.result <- result
		return w
	}
	t.printStarts[w] = struct{}{}
	return w
}

func (w *printStartWaiter) finishLocked(result printStartResult) {
	if w.done {
		return
	}
	w.done = true
	delete(w.tracker.printStarts, w)
	w.result <- result
}

func (w *printStartWaiter) interruptLocked() {
	if w.done {
		return
	}
	w.done = true
	delete(w.tracker.printStarts, w)
	w.result <- printStartResult{interrupted: true}
}

func (w *printStartWaiter) cancel() {
	w.tracker.mu.Lock()
	defer w.tracker.mu.Unlock()
	if !w.done {
		w.done = true
		delete(w.tracker.printStarts, w)
	}
}

func (t *eventTracker) printStarted(deviceID string, started event.JobStarted) {
	t.mu.Lock()
	defer t.mu.Unlock()
	result := printStartResult{jobID: started.JobID, deviceID: deviceID, path: started.Path, displayName: started.DisplayName}
	// Keep command-to-job evidence until a queued head can reconcile it.
	t.startedByCommand[started.CommandID] = result
	for waiter := range t.printStarts {
		if waiter.commandID == started.CommandID {
			waiter.finishLocked(result)
		}
	}
}

type printSettlement struct {
	outcome     string
	interrupted bool
}

func (t *eventTracker) registerPrintSettlement(jobID string) chan printSettlement {
	result := make(chan printSettlement, 1)
	t.mu.Lock()
	defer t.mu.Unlock()
	if outcome, ok := t.printSettled[jobID]; ok {
		result <- printSettlement{outcome: outcome}
		return result
	}
	t.printSettlements[jobID] = result
	return result
}

func (t *eventTracker) cancelPrintSettlement(jobID string, result chan printSettlement) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if current, ok := t.printSettlements[jobID]; ok && current == result {
		delete(t.printSettlements, jobID)
	}
}

func (t *eventTracker) printEnded(settled event.JobSettled) {
	t.mu.Lock()
	defer t.mu.Unlock()
	// Keep terminal evidence until a queued head can reconcile it.
	t.printSettled[settled.JobID] = settled.Outcome
	if result, ok := t.printSettlements[settled.JobID]; ok {
		delete(t.printSettlements, settled.JobID)
		result <- printSettlement{outcome: settled.Outcome}
	}
}

type queueReceipt struct {
	id       string
	position int
}

type queueView struct {
	ID        string `json:"queue_id"`
	Name      string `json:"name"`
	Status    string `json:"status"`
	Position  int    `json:"position"`
	CanResume bool   `json:"can_resume"`
	Error     string `json:"error,omitempty"`
}

type queueSnapshot struct {
	RecoveryRequired bool        `json:"recovery_required"`
	Blocked          bool        `json:"blocked"`
	Bytes            int64       `json:"bytes"`
	MaxBytes         int64       `json:"max_bytes"`
	Jobs             []queueView `json:"jobs"`
}

func (m *module) checkUploadAccess(ctx context.Context, principal, deviceID string) error {
	return m.checkJobAccess(ctx, &uploadJob{principal: principal, deviceID: deviceID})
}

func (m *module) checkModuleAccess(ctx context.Context, deviceID string) error {
	if m.access == nil {
		return fmt.Errorf("%w: access client is unavailable", errQueueAccessUnavailable)
	}
	for _, check := range []accessapi.CheckParams{
		{Action: queueActionOperate, ObjectType: queueObjectDevice, ObjectID: deviceID},
		{Action: queueActionReadStorage, ObjectType: queueObjectResource, ObjectID: queueObjectStorage},
	} {
		decision, err := m.access.Check(ctx, check)
		if err != nil {
			return fmt.Errorf("%w: module grant check failed: %w", errQueueAccessUnavailable, err)
		}
		if !decision.Allowed {
			return fmt.Errorf("%w: module lacks %s for %s", errQueuePermission, check.Action, check.ObjectID)
		}
	}
	return nil
}

func (m *module) checkOperateAccess(ctx context.Context, principal, deviceID string) error {
	if m.access == nil {
		return fmt.Errorf("%w: access client is unavailable", errQueueAccessUnavailable)
	}
	decision, err := m.access.Check(ctx, accessapi.CheckParams{
		Subject:    principal,
		Action:     queueActionOperate,
		ObjectType: queueObjectDevice,
		ObjectID:   deviceID,
	})
	if err != nil {
		return fmt.Errorf("%w: check printer permission: %w", errQueueAccessUnavailable, err)
	}
	if !decision.Allowed {
		return fmt.Errorf("%w: operate is not allowed on printer %s", errQueuePermission, deviceID)
	}
	return nil
}

func (m *module) checkJobAccess(ctx context.Context, job *uploadJob) error {
	if err := m.checkModuleAccess(ctx, job.deviceID); err != nil {
		return err
	}
	if m.access == nil {
		return fmt.Errorf("%w: access client is unavailable", errQueueAccessUnavailable)
	}
	checks := []accessapi.CheckParams{
		{
			Subject:    job.principal,
			Action:     queueActionOperate,
			ObjectType: queueObjectDevice,
			ObjectID:   job.deviceID,
		},
		{
			Subject:    job.principal,
			Action:     queueActionReadStorage,
			ObjectType: queueObjectResource,
			ObjectID:   queueObjectStorage,
		},
	}
	for _, check := range checks {
		decision, err := m.access.Check(ctx, check)
		if err != nil {
			return fmt.Errorf("%w: authorization check failed: %w", errQueueAccessUnavailable, err)
		}
		if !decision.Allowed {
			return fmt.Errorf("%w: %s is not allowed for %s", errQueuePermission, check.Action, check.ObjectID)
		}
	}
	return nil
}

func (m *module) enqueueUpload(ctx context.Context, job uploadJob) (queueReceipt, error) {
	op := m.printerOperation(job.deviceID)
	op.admission.Lock()
	defer op.admission.Unlock()
	if err := ctx.Err(); err != nil {
		return queueReceipt{}, err
	}
	m.queueMu.Lock()
	defer m.queueMu.Unlock()
	if err := ctx.Err(); err != nil {
		return queueReceipt{}, err
	}

	if m.queues == nil {
		m.queues = make(map[string]*printerQueue)
	}
	queue := m.queues[job.deviceID]
	if queue == nil {
		queue = &printerQueue{}
		m.queues[job.deviceID] = queue
	}
	if queue.blocked {
		return queueReceipt{}, errQueueBlocked
	}
	for _, queued := range queue.jobs {
		if samePath("usb/"+queued.name, "usb/"+job.name) {
			return queueReceipt{}, errQueueDestinationQueued
		}
	}
	if len(queue.jobs) >= maxQueuedJobs || queue.bytes+job.size > maxQueuedBytes {
		return queueReceipt{}, errQueueFull
	}

	job.id = fmt.Sprintf("q-%d", atomic.AddUint64(&m.nextQueueID, 1))
	job.status = "queued"
	queued := &job
	queue.jobs = append(queue.jobs, queued)
	queue.bytes += job.size
	receipt := queueReceipt{id: job.id, position: len(queue.jobs)}
	if !queue.running {
		queue.running = true
		go m.runUploadQueue(job.deviceID, queue)
	}

	return receipt, nil
}

func (m *module) runUploadQueue(deviceID string, queue *printerQueue) {
	for {
		m.queueMu.Lock()
		if queue.blocked || len(queue.jobs) == 0 {
			queue.running = false
			m.queueMu.Unlock()
			return
		}
		job := queue.jobs[0]
		job.status = "processing"
		m.queueMu.Unlock()

		op := m.printerOperation(deviceID)
		err := op.lockContext(m.workerContext())
		if err == nil {
			err = m.processUploadJob(job)
			op.unlock()
		}

		m.queueMu.Lock()
		if err != nil && isExplicitlyCancelledTransfer(err) {
			queue.bytes -= job.size
			queue.jobs = queue.jobs[1:]
			queue.running = true
			m.queueMu.Unlock()
			if removeErr := os.Remove(filepath.Join(m.dataDir(), "print", job.source)); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				fmt.Fprintf(os.Stderr, "prusaraker: upload %s was cancelled but staged source cleanup failed: %v\n", job.id, removeErr)
			}
			fmt.Fprintf(os.Stderr, "prusaraker: upload %s for printer %s was cancelled and discarded\n", job.id, deviceID)
			continue
		}
		if err != nil {
			job.status = "failed"
			job.err = err.Error()
			queue.blocked = true
			queue.running = false
			m.queueMu.Unlock()
			fmt.Fprintf(os.Stderr, "prusaraker: upload %s for printer %s failed: %v\n", job.id, deviceID, err)
			return
		}
		queue.bytes -= job.size
		queue.jobs = queue.jobs[1:]
		m.queueMu.Unlock()
		if removeErr := os.Remove(filepath.Join(m.dataDir(), "print", job.source)); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			fmt.Fprintf(os.Stderr, "prusaraker: upload %s landed but staged source cleanup failed: %v\n", job.id, removeErr)
		}
	}
}

func (m *module) processUploadJob(job *uploadJob) error {
	base := m.workerContext()
	accessCtx, accessCancel := context.WithTimeout(base, accessCheckTimeout)
	if err := m.checkJobAccess(accessCtx, job); err != nil {
		accessCancel()
		return err
	}
	accessCancel()

	pathOnPrinter := nonEmpty(job.landedPath, "usb/"+job.name)
	if job.retry {
		if job.replaceAttempted && !job.replaceSettled {
			return errors.New("replacement outcome is unknown; inspect the printer and discard this job before retrying")
		}
		// The SDK has no immutable printer-file identity, so a saved path is not proof of the uploaded content.
		if job.print && job.attempted && !job.printAttempted {
			return errors.New("cannot safely print a previously transferred file after a failure; discard and re-upload it")
		}
		if err := m.reconcileJob(base, job, pathOnPrinter); err != nil {
			return err
		}
		if job.printSettled {
			return nil
		}
		job.retry = false
	}

	if job.landed {
		if !job.print || job.handoff {
			return nil
		}
		return m.startAndWaitPrint(job, pathOnPrinter)
	}

	if err := m.sourceReady(job); err != nil {
		return err
	}
	transferCtx, cancel := context.WithTimeout(base, transferTimeout)
	defer cancel()
	if m.events == nil {
		return errors.New("cannot confirm transfer settlement: event tracker is unavailable")
	}
	releaseDispatch, coverageID, err := m.prepareQueuedDispatchRetry(transferCtx, job, pathOnPrinter, false)
	if err != nil {
		return err
	}
	if err := m.replaceDestination(transferCtx, job, pathOnPrinter); err != nil {
		releaseDispatch()
		return err
	}
	waiter, err := m.newTransferWaiter(coverageID)
	if err != nil {
		releaseDispatch()
		return err
	}
	job.attempted = true
	sendRPC, sendCancel := context.WithTimeout(transferCtx, rpcTimeout)
	sent, err := m.devices.Send(sendRPC, deviceapi.SendParams{
		ID:           job.deviceID,
		Storage:      deviceapi.ModuleDataStorage,
		Source:       job.source,
		Path:         pathOnPrinter,
		KeepBoth:     false,
		DeleteSource: false,
	})
	sendCancel()
	releaseDispatch()
	if err != nil {
		waiter.cancel()
		if definiteTransferError(err) {
			job.attempted = false
			job.transferID = ""
			job.transferSettled = false
		}
		return fmt.Errorf("send queued file: %w", err)
	}
	if sent.TransferID == "" {
		waiter.cancel()
		return errors.New("send returned no transfer ID; transfer outcome is unknown")
	}
	job.transferID = sent.TransferID
	job.landedPath = nonEmpty(sent.Path, pathOnPrinter)
	if err := m.waitForTransfer(transferCtx, waiter, sent.TransferID); err != nil {
		job.transferSettled = transferWasSettled(err)
		return err
	}
	job.transferSettled = true
	if err := m.waitForLanding(transferCtx, job, job.landedPath); err != nil {
		return err
	}
	job.landed = true
	if !job.print || job.handoff {
		return nil
	}
	return m.startAndWaitPrint(job, job.landedPath)
}

func (m *module) reconcileJob(ctx context.Context, job *uploadJob, target string) error {
	if !job.landed && job.attempted {
		if job.transferID == "" {
			return errors.New("transfer outcome is unknown; inspect the printer and discard this job before retrying")
		}
		transferCtx, cancel := context.WithTimeout(ctx, transferTimeout)
		defer cancel()
		if !job.transferSettled {
			waiter, err := m.newTransferWaiter(0)
			if err != nil {
				return err
			}
			if err := m.waitForTransfer(transferCtx, waiter, job.transferID); err != nil {
				job.transferSettled = transferWasSettled(err)
				return err
			}
			job.transferSettled = true
		}
		if err := m.waitForLanding(transferCtx, job, target); err != nil {
			return err
		}
		job.landed = true
	}
	if !job.print || !job.landed || !job.printAttempted || job.printSettled {
		return nil
	}
	if job.printOutcome != "" {
		if err := requireFinishedPrint(job.printID, job.printOutcome); err != nil {
			return err
		}
		job.printSettled = true
		return nil
	}
	if job.printID == "" && job.printCommandID != "" && m.events != nil {
		id, err := m.events.startedForCommand(job.printCommandID, job.deviceID, target)
		if err != nil {
			return err
		}
		job.printID = id
	}
	if job.printID == "" {
		return errors.New("print outcome is unknown; inspect the printer and discard this job before retrying")
	}
	printCtx, cancel := context.WithTimeout(ctx, printTimeout)
	defer cancel()
	if err := m.reconcilePrint(printCtx, job, job.printID); err != nil {
		return err
	}
	job.printSettled = true
	return nil
}

func (m *module) startAndWaitPrint(job *uploadJob, target string) error {
	ctx, cancel := context.WithTimeout(m.workerContext(), printTimeout)
	defer cancel()
	if m.events == nil {
		return errors.New("cannot confirm print start: event tracker is unavailable")
	}
	if err := m.waitForPrinterIdle(ctx, job.deviceID); err != nil {
		return fmt.Errorf("wait for printer before print: %w", err)
	}
	if err := m.waitForWritableLanding(ctx, job, target); err != nil {
		return err
	}
	releaseDispatch, _, err := m.prepareQueuedDispatchRetry(ctx, job, target, true)
	if err != nil {
		return err
	}
	job.printAttempted = true
	printRPC, printCancel := context.WithTimeout(ctx, rpcTimeout)
	started, err := m.devices.Print(printRPC, deviceapi.PrintParams{
		ID:       job.deviceID,
		Path:     target,
		KeepBoth: false,
	})
	printCancel()
	releaseDispatch()
	if err != nil {
		if definiteStartError(err) {
			job.printAttempted = false
			job.printCommandID = ""
			job.printID = ""
			job.printOutcome = ""
		}
		return fmt.Errorf("start queued print: %w", err)
	}
	if started.CommandID == "" {
		return errors.New("print returned no command ID; print outcome is unknown")
	}
	job.printCommandID = started.CommandID
	printID, err := m.waitForPrintStart(ctx, started.CommandID, job.deviceID, target)
	if err != nil {
		return err
	}
	job.printID = printID
	if err := m.waitForPrintSettlement(ctx, job, printID); err != nil {
		return err
	}
	job.printSettled = true
	return nil
}

// Checks happen after the fleet dispatch wait; event callbacks remain free to invalidate printer state.
func (m *module) prepareQueuedDispatchRetry(ctx context.Context, job *uploadJob, target string, printing bool) (func(), uint64, error) {
	for {
		coverageID, err := m.events.waitCoverage(ctx)
		if err != nil {
			return nil, 0, fmt.Errorf("wait for event coverage: %w", err)
		}
		release, err := m.prepareQueuedDispatch(ctx, job, coverageID, target, printing)
		if err == nil {
			return release, coverageID, nil
		}
		if !errors.Is(err, errDispatchStateChanged) && !errors.Is(err, errPrinterActive) && !errors.Is(err, errPrintStartInFlight) {
			return nil, 0, err
		}
		if _, unresolved := m.printerOperation(job.deviceID).unresolvedGeneration(); unresolved {
			return nil, 0, errQueueRecoveryRequired
		}
		timer := time.NewTimer(settlementRetryDelay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, 0, ctx.Err()
		}
	}
}

func (m *module) prepareQueuedDispatch(ctx context.Context, job *uploadJob, coverageID uint64, target string, printing bool) (func(), error) {
	release, ok := m.events.beginDispatch(coverageID)
	if !ok {
		return nil, errEventStreamInterrupted
	}
	prepared := false
	defer func() {
		if !prepared {
			release()
		}
	}()
	checkCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if err := checkCtx.Err(); err != nil {
		return nil, err
	}
	if printing {
		file, found, err := m.findDestination(checkCtx, job, target)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, errors.New("uploaded file is missing before print start")
		}
		if err := landedFile(file, job.size, target); err != nil {
			return nil, err
		}
	} else if err := m.ensureDestinationReplaceable(checkCtx, job, target); err != nil {
		return nil, err
	}
	if printing {
		if err := m.ensurePrinterIdle(checkCtx, job); err != nil {
			return nil, err
		}
	}
	gate := m.printerOperation(job.deviceID)
	revision := gate.revisionNow()
	if err := m.checkJobAccess(checkCtx, job); err != nil {
		return nil, err
	}
	if err := checkCtx.Err(); err != nil {
		return nil, err
	}
	allowed := gate.idleAt(revision)
	if !printing {
		// An external print may start during the final authorization check;
		// that does not make a storage transfer unsafe. Starting/in-flight
		// operations still do.
		allowed = gate.transferAllowedAt(gate.revisionNow())
	}
	if !m.events.coverageCurrent(coverageID) {
		return nil, errEventStreamInterrupted
	}
	if !allowed {
		return nil, errDispatchStateChanged
	}
	prepared = true
	return release, nil
}

func (m *module) reconcilePrint(ctx context.Context, job *uploadJob, printID string) error {
	if m.events != nil {
		if outcome, ok := m.events.settledPrint(printID); ok {
			job.printOutcome = outcome
			return requireFinishedPrint(printID, outcome)
		}
	}
	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	jobs, err := m.devices.Jobs(rpcCtx, deviceapi.JobsParams{ID: job.deviceID})
	if err != nil {
		return m.waitForPrintSettlement(ctx, job, printID)
	}
	for _, candidate := range []*deviceapi.Job{jobs.Current, jobs.Last} {
		if candidate == nil || candidate.ID != printID {
			continue
		}
		if candidate.Ended != nil {
			job.printOutcome = candidate.Outcome
			return requireFinishedPrint(printID, candidate.Outcome)
		}
		return m.waitForPrintSettlement(ctx, job, printID)
	}
	return errors.New("print outcome is unknown; inspect the printer and discard this job before retrying")
}

func (m *module) sourceReady(job *uploadJob) error {
	info, err := os.Stat(filepath.Join(m.dataDir(), "print", job.source))
	if err != nil {
		return fmt.Errorf("staged source is unavailable before replacement: %w", err)
	}
	if info.IsDir() || info.Size() != job.size {
		return fmt.Errorf("staged source changed before replacement")
	}
	return nil
}

func (m *module) reserveDirectStart(ctx context.Context, deviceID string) (*printerGate, uint64, uint64, error) {
	if m.events == nil {
		return nil, 0, 0, errors.New("event tracker is unavailable")
	}
	coverageID, err := m.events.waitCoverage(ctx)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("wait for event coverage: %w", err)
	}
	gate := m.printerOperation(deviceID)
	gate.admission.Lock()
	if m.queueHasJobs(deviceID) || gate.startingNow() {
		gate.admission.Unlock()
		return nil, 0, 0, errors.New("a queued or active print owns this printer")
	}
	gate.admission.Unlock()
	revision := gate.revisionNow()
	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	jobs, err := m.devices.Jobs(rpcCtx, deviceapi.JobsParams{ID: deviceID})
	cancel()
	if err != nil {
		return nil, 0, 0, err
	}
	if jobs.Current != nil && jobs.Current.Ended == nil {
		if gate.observeActiveAt(jobs.Current.ID, revision) {
			gate.markUncertain()
		}
		return nil, 0, 0, errors.New("printer is already printing; inspect it, then resume this queue job")
	}
	gate.admission.Lock()
	defer gate.admission.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, 0, 0, err
	}
	if !m.events.coverageCurrent(coverageID) {
		return nil, 0, 0, errEventStreamInterrupted
	}
	if m.queueHasJobs(deviceID) {
		return nil, 0, 0, errors.New("a queued upload owns this printer")
	}
	generation, ok := gate.reconcileIdleAndReserve(revision)
	if !ok {
		return nil, 0, 0, errors.New("printer ownership changed before reservation")
	}
	return gate, generation, coverageID, nil
}

func (m *module) recoverDirectStart(ctx context.Context, deviceID string) error {
	if m.events == nil {
		return errors.New("event tracker is unavailable")
	}
	coverageID, err := m.events.waitCoverage(ctx)
	if err != nil {
		return fmt.Errorf("wait for event coverage: %w", err)
	}
	gate := m.printerOperation(deviceID)
	gate.admission.Lock()
	generation, ok := gate.unresolvedGeneration()
	gate.admission.Unlock()
	if !ok {
		return errors.New("no unresolved direct start is waiting for recovery")
	}

	revision := gate.revisionNow()
	for attempt := 0; attempt < 2; attempt++ {
		rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
		jobs, err := m.devices.Jobs(rpcCtx, deviceapi.JobsParams{ID: deviceID})
		cancel()
		if err != nil {
			return err
		}
		if jobs.Current != nil && jobs.Current.Ended == nil {
			return errors.New("printer is active; do not recover the direct start")
		}
		if attempt == 0 {
			timer := time.NewTimer(recoveryCheckDelay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
	}
	gate.admission.Lock()
	defer gate.admission.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if gate.revisionNow() != revision || !m.events.coverageCurrent(coverageID) {
		return errors.New("printer state changed during recovery; inspect it and try again")
	}
	if !gate.clearUnresolvedStart(generation, revision) {
		return errors.New("no unresolved direct start is waiting for recovery")
	}
	return nil
}

func (m *module) waitForPrinterIdle(ctx context.Context, deviceID string) error {
	gate := m.printerOperation(deviceID)
	for {
		if err := m.ensureNoActivePrint(ctx, deviceID); err == nil {
			return nil
		} else {
			if _, unresolved := gate.unresolvedGeneration(); unresolved {
				return errQueueRecoveryRequired
			}
			if !errors.Is(err, errPrinterActive) && !errors.Is(err, errPrintStartInFlight) && !gate.activeNow() {
				return err
			}
		}

		timer := time.NewTimer(recoveryCheckDelay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func (m *module) ensurePrinterIdle(ctx context.Context, job *uploadJob) error {
	if err := m.ensureNoActivePrint(ctx, job.deviceID); err != nil {
		return fmt.Errorf("check printer before starting print: %w", err)
	}
	return nil
}

func (m *module) ensureNoActivePrint(ctx context.Context, deviceID string) error {
	gate := m.printerOperation(deviceID)
	revision := gate.revisionNow()
	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	jobs, err := m.devices.Jobs(rpcCtx, deviceapi.JobsParams{ID: deviceID})
	if err != nil {
		return err
	}
	if jobs.Current != nil && jobs.Current.Ended == nil {
		if gate.observeActiveAt(jobs.Current.ID, revision) {
			gate.markUncertain()
		}
		return errPrinterActive
	}
	gate.reconcileIdle(revision)
	if gate.busy() {
		return errPrintStartInFlight
	}
	return nil
}

func definiteTransferError(err error) bool {
	return errors.Is(err, deviceapi.ErrDenied) ||
		errors.Is(err, deviceapi.ErrInvalidQuery) ||
		errors.Is(err, deviceapi.ErrNoFile) ||
		errors.Is(err, deviceapi.ErrNoDevice) ||
		errors.Is(err, deviceapi.ErrNotReady) ||
		errors.Is(err, deviceapi.ErrBusy) ||
		errors.Is(err, deviceapi.ErrNameTaken)
}

func definiteStartError(err error) bool {
	return errors.Is(err, deviceapi.ErrPrintRefused) ||
		errors.Is(err, deviceapi.ErrNameTaken) ||
		errors.Is(err, deviceapi.ErrNoFile) ||
		errors.Is(err, deviceapi.ErrDenied) ||
		errors.Is(err, deviceapi.ErrInvalidQuery) ||
		errors.Is(err, deviceapi.ErrVerbUnknown) ||
		errors.Is(err, deviceapi.ErrArgument) ||
		errors.Is(err, deviceapi.ErrNoDevice) ||
		errors.Is(err, deviceapi.ErrNotReady) ||
		errors.Is(err, deviceapi.ErrBusy)
}

func (m *module) trackDirectPrint(deviceID, commandID string, generation uint64, target string) {
	if commandID == "" || m.events == nil {
		return // No exact correlation: retain the fence until explicit recovery.
	}
	gate := m.printerOperation(deviceID)
	waiter := m.events.registerPrintStart(commandID)
	go func() {
		defer waiter.cancel()
		timer := time.NewTimer(printStartTimeout)
		defer timer.Stop()
		select {
		case result := <-waiter.result:
			if result.validate(deviceID, target) == nil {
				gate.clearStarting(generation)
			}
		case <-timer.C:
		case <-m.workerContext().Done():
		}
	}()
}

func (m *module) ensureDestinationReplaceable(ctx context.Context, job *uploadJob, target string) error {
	file, found, err := m.findDestination(ctx, job, target)
	if err != nil {
		return fmt.Errorf("inspect %s before replacing: %w", target, err)
	}
	if !found {
		return nil
	}
	if file.Folder {
		return fmt.Errorf("refusing %s: the printer holds a folder there", target)
	}
	if file.ReadOnly {
		return fmt.Errorf("refusing to replace %s: the printer marks it read-only", target)
	}
	jobs, err := m.devices.Jobs(ctx, deviceapi.JobsParams{ID: job.deviceID})
	if err != nil {
		return fmt.Errorf("inspect the printer before replacing %s: %w", target, err)
	}
	if jobs.Current != nil && jobs.Current.Ended == nil && sameJobDestination(jobs.Current, target) {
		return fmt.Errorf("refusing to replace %s while the printer is printing it", target)
	}
	return nil
}

func (m *module) replaceDestination(ctx context.Context, job *uploadJob, target string) error {
	file, found, err := m.findDestination(ctx, job, target)
	if err != nil {
		return fmt.Errorf("inspect %s before replacing: %w", target, err)
	}
	if !found {
		return nil
	}
	if file.Folder {
		return fmt.Errorf("refusing %s: the printer holds a folder there", target)
	}
	if file.ReadOnly {
		return fmt.Errorf("refusing to replace %s: the printer marks it read-only", target)
	}
	jobs, err := m.devices.Jobs(ctx, deviceapi.JobsParams{ID: job.deviceID})
	if err != nil {
		return fmt.Errorf("inspect the printer before replacing %s: %w", target, err)
	}
	if jobs.Current != nil && jobs.Current.Ended == nil && sameJobDestination(jobs.Current, target) {
		return fmt.Errorf("refusing to replace %s while the printer is printing it", target)
	}

	job.replaceAttempted = true
	result, err := m.devices.Command(ctx, deviceapi.CommandParams{
		ID:   job.deviceID,
		Verb: printerDeleteFileVerb,
		Args: map[string]string{"path": target},
	})
	if err != nil {
		return fmt.Errorf("delete existing %s before upload: %w", target, err)
	}
	if !result.OK {
		job.replaceAttempted = false
		return fmt.Errorf("delete existing %s before upload: %s", target, nonEmpty(result.MachineReason, "the printer refused the deletion"))
	}
	job.replaceSettled = true
	return nil
}

func (m *module) newTransferWaiter(coverageID uint64) (*transferWaiter, error) {
	if m.events == nil {
		return nil, errors.New("cannot confirm transfer settlement: event tracker is unavailable")
	}
	return m.events.registerTransfer(coverageID)
}

func (m *module) waitForTransfer(ctx context.Context, waiter *transferWaiter, transferID string) error {
	if transferID == "" {
		return errors.New("transfer outcome is unknown because Connect returned no transfer ID")
	}
	waiter.bind(transferID)
	select {
	case result := <-waiter.result:
		if result.err != nil {
			return result.err
		}
		if result.state != event.TransferDone {
			return &settledTransferError{transferID: transferID, state: result.state, reason: result.reason}
		}
		return nil
	case <-ctx.Done():
		waiter.cancel()
		return fmt.Errorf("wait for transfer %s: %w", transferID, ctx.Err())
	}
}

type transferOutcome struct {
	state  string
	reason string
	err    error
}

type settledTransferError struct {
	transferID string
	state      string
	reason     string
}

func (e *settledTransferError) Error() string {
	return fmt.Sprintf("transfer %s settled as %s: %s", e.transferID, e.state, nonEmpty(e.reason, "the printer did not confirm the transfer"))
}

func transferWasSettled(err error) bool {
	var settled *settledTransferError
	return errors.As(err, &settled)
}

func isExplicitlyCancelledTransfer(err error) bool {
	var settled *settledTransferError
	return errors.As(err, &settled) && settled.state == event.TransferCancelled
}

func (m *module) waitForLanding(ctx context.Context, job *uploadJob, target string) error {
	return m.waitForLandingWithin(ctx, job, target, landingConfirmTimeout, landingRetryDelay, false)
}

func (m *module) waitForWritableLanding(ctx context.Context, job *uploadJob, target string) error {
	return m.waitForLandingWithin(ctx, job, target, printTimeout, landingRetryDelay, true)
}

func (m *module) waitForLandingWithin(ctx context.Context, job *uploadJob, target string, timeout, retryDelay time.Duration, requireWritable bool) error {
	deadline, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	lastObservation := "the printer did not list the file"
	for {
		file, found, err := m.findDestination(deadline, job, target)
		if err != nil {
			lastObservation = err.Error()
		} else if found {
			if err := landedFile(file, job.size, target); err == nil {
				return nil
			} else if !requireWritable && !file.Folder && file.Size == job.size {
				// xBuddy reports a complete file as read-only while its print
				// preview or end-of-print screen still has it open. That is a
				// successful upload, but it is not ready to print yet.
				return nil
			} else if file.ReadOnly {
				lastObservation = fmt.Sprintf("printer reports size %d and read-only=true", file.Size)
			} else {
				return err
			}
		} else {
			lastObservation = "the printer did not list the destination"
		}

		timer := time.NewTimer(retryDelay)
		select {
		case <-timer.C:
		case <-deadline.Done():
			if ctx.Err() != nil {
				return fmt.Errorf("wait for %s to land: %w", target, ctx.Err())
			}
			if requireWritable {
				return fmt.Errorf("wait for %s to become writable: timed out after %s (%s)", target, timeout, lastObservation)
			}
			return fmt.Errorf("confirm %s after transfer: timed out after %s (%s)", target, timeout, lastObservation)
		}
	}
}

func (m *module) waitForPrintStart(ctx context.Context, commandID, deviceID, target string) (string, error) {
	if commandID == "" {
		return "", errors.New("print outcome is unknown because Connect returned no command ID")
	}
	if m.events == nil {
		return "", errors.New("cannot confirm print start: event tracker is unavailable")
	}
	deadline, cancel := context.WithTimeout(ctx, printStartTimeout)
	defer cancel()
	waiter := m.events.registerPrintStart(commandID)
	select {
	case result := <-waiter.result:
		if err := result.validate(deviceID, target); err != nil {
			return "", err
		}
		return result.jobID, nil
	case <-deadline.Done():
		waiter.cancel()
		return "", fmt.Errorf("the printer did not start command %s before the deadline: %w", commandID, deadline.Err())
	}
}

func (m *module) waitForPrintSettlement(ctx context.Context, job *uploadJob, printID string) error {
	if m.events == nil {
		return errors.New("cannot confirm print settlement: event tracker is unavailable")
	}
	settled := m.events.registerPrintSettlement(printID)
	defer m.events.cancelPrintSettlement(printID, settled)
	ticker := time.NewTicker(settlementPollDelay)
	defer ticker.Stop()
	for {
		select {
		case result := <-settled:
			if result.interrupted {
				return errEventStreamInterrupted
			}
			job.printOutcome = result.outcome
			return requireFinishedPrint(printID, result.outcome)
		case <-ticker.C:
			rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
			jobs, err := m.devices.Jobs(rpcCtx, deviceapi.JobsParams{ID: job.deviceID})
			cancel()
			if err != nil {
				continue
			}
			for _, candidate := range []*deviceapi.Job{jobs.Current, jobs.Last} {
				if candidate != nil && candidate.ID == printID && candidate.Ended != nil {
					job.printOutcome = candidate.Outcome
					return requireFinishedPrint(printID, candidate.Outcome)
				}
			}
		case <-ctx.Done():
			return fmt.Errorf("wait for print %s: %w", printID, ctx.Err())
		}
	}
}

func requireFinishedPrint(printID, outcome string) error {
	if outcome != event.JobFinished {
		return fmt.Errorf("print %s settled as %s; queue remains blocked", printID, nonEmpty(outcome, event.JobUnknown))
	}
	return nil
}

func currentJobStarted(job *deviceapi.Job, target string, startedAt time.Time) bool {
	return job != nil && !job.Started.IsZero() && sameJobDestination(job, target) &&
		!job.Started.Before(startedAt.Add(-time.Second))
}

func sameJobDestination(job *deviceapi.Job, target string) bool {
	if job == nil || !samePath(path.Dir(normalizePrinterPath(job.Path)), path.Dir(normalizePrinterPath(target))) {
		return false
	}
	match, ambiguous := destinationMatch(deviceapi.File{Path: normalizePrinterPath(job.Path), Name: path.Base(job.Path), DisplayName: job.DisplayName}, normalizePrinterPath(target))
	return match && !ambiguous
}

func landedFile(file deviceapi.File, size int64, target string) error {
	if file.Folder {
		return fmt.Errorf("confirm %s after transfer: the printer holds a folder there", target)
	}
	if file.ReadOnly {
		return fmt.Errorf("confirm %s after transfer: the printer still marks it read-only", target)
	}
	if file.Size != size {
		return fmt.Errorf("confirm %s after transfer: printer reports %d bytes, want %d", target, file.Size, size)
	}
	return nil
}

func (m *module) findDestination(ctx context.Context, job *uploadJob, target string) (deviceapi.File, bool, error) {
	for offset := 0; ; {
		listing, err := m.devices.Files(ctx, deviceapi.FilesParams{
			ID:     job.deviceID,
			Path:   "usb",
			Limit:  maxFileListingPage,
			Offset: offset,
		})
		if err != nil {
			return deviceapi.File{}, false, err
		}
		if listing.Entry == nil || !listing.Entry.Folder {
			return deviceapi.File{}, false, errors.New("the printer did not return usb as a folder")
		}
		for _, file := range listing.Items {
			match, ambiguous := destinationMatch(file, target)
			if ambiguous {
				return deviceapi.File{}, false, fmt.Errorf("refusing %s: the printer returned an ambiguous FAT short-name match", target)
			}
			if match {
				return file, true, nil
			}
		}
		if listing.Total <= offset+len(listing.Items) || len(listing.Items) == 0 {
			return deviceapi.File{}, false, nil
		}
		offset += len(listing.Items)
	}
}

func destinationMatch(file deviceapi.File, target string) (match, ambiguous bool) {
	name := path.Base(target)
	shortName := path.Base(file.Path)
	shortMatches := strings.EqualFold(file.Name, name) || strings.EqualFold(shortName, name)
	longMatches := file.DisplayName != "" && strings.EqualFold(file.DisplayName, name)
	pathMatches := strings.EqualFold(file.Path, target)

	if longMatches {
		return true, false
	}
	if shortMatches && file.DisplayName != "" {
		return false, true
	}
	if pathMatches && file.DisplayName == "" {
		return true, false
	}
	return false, false
}

func sameDestination(file deviceapi.File, target string) bool {
	match, _ := destinationMatch(file, target)
	return match
}

func samePath(left, right string) bool {
	return strings.EqualFold(normalizePrinterPath(left), normalizePrinterPath(right))
}

func normalizePrinterPath(value string) string {
	return strings.TrimPrefix(path.Clean("/"+value), "/")
}

func (m *module) queueHasJobs(deviceID string) bool {
	m.queueMu.Lock()
	defer m.queueMu.Unlock()
	queue := m.queues[deviceID]
	return queue != nil && len(queue.jobs) > 0
}

func (m *module) destinationQueued(deviceID, name string) bool {
	target := "usb/" + name
	m.queueMu.Lock()
	defer m.queueMu.Unlock()
	queue := m.queues[deviceID]
	if queue == nil {
		return false
	}
	for _, job := range queue.jobs {
		if samePath("usb/"+job.name, target) {
			return true
		}
	}
	return false
}

func (m *module) printerOperation(deviceID string) *printerGate {
	m.operationMu.Lock()
	defer m.operationMu.Unlock()
	if m.operations == nil {
		m.operations = make(map[string]*printerGate)
	}
	if op := m.operations[deviceID]; op != nil {
		return op
	}
	op := &printerGate{operation: make(chan struct{}, 1), finished: make(map[string]struct{})}
	op.operation <- struct{}{}
	m.operations[deviceID] = op
	return op
}

func (m *module) setPrinterActive(deviceID, jobID string, active bool) {
	gate := m.printerOperation(deviceID)
	if active {
		gate.setActive(jobID)
	} else {
		gate.finishActive(jobID)
	}
}

func (m *module) markPrinterActivityUncertain() {
	m.operationMu.Lock()
	gates := make([]*printerGate, 0, len(m.operations))
	for _, gate := range m.operations {
		gates = append(gates, gate)
	}
	m.operationMu.Unlock()
	for _, gate := range gates {
		gate.markUncertain()
	}
}

func (m *module) workerContext() context.Context {
	if m.ctx != nil {
		return m.ctx
	}
	return context.Background()
}

func canResumeQueueJob(job *uploadJob) bool {
	if job == nil || job.status != "failed" {
		return false
	}
	if job.replaceAttempted && !job.replaceSettled {
		return false
	}
	if job.attempted && job.transferSettled && !job.landed {
		return false
	}
	if job.print && job.attempted && !job.printAttempted {
		return false
	}
	if (job.attempted && job.transferID == "") || (job.printAttempted && job.printID == "" && job.printOutcome == "") {
		return false
	}
	return true
}

func (m *module) queueSnapshot(deviceID string) queueSnapshot {
	_, recoveryRequired := m.printerOperation(deviceID).unresolvedGeneration()
	m.queueMu.Lock()
	defer m.queueMu.Unlock()

	queue := m.queues[deviceID]
	if queue == nil {
		return queueSnapshot{RecoveryRequired: recoveryRequired, MaxBytes: maxQueuedBytes, Jobs: []queueView{}}
	}
	out := queueSnapshot{
		RecoveryRequired: recoveryRequired,
		Blocked:          queue.blocked,
		Bytes:            queue.bytes,
		MaxBytes:         maxQueuedBytes,
		Jobs:             make([]queueView, 0, len(queue.jobs)),
	}
	for index, job := range queue.jobs {
		out.Jobs = append(out.Jobs, queueView{
			ID:        job.id,
			Name:      job.name,
			Status:    job.status,
			Position:  index + 1,
			CanResume: canResumeQueueJob(job),
			Error:     job.err,
		})
	}
	return out
}

func (m *module) resumeQueue(deviceID, queueID string) error {
	gate := m.printerOperation(deviceID)
	gate.admission.Lock()
	defer gate.admission.Unlock()
	if _, required := gate.unresolvedGeneration(); required {
		return errors.New("inspect the printer and recover its unresolved operation before resuming")
	}
	m.queueMu.Lock()
	defer m.queueMu.Unlock()

	queue := m.queues[deviceID]
	if queue == nil || len(queue.jobs) == 0 || queue.jobs[0].id != queueID || !queue.blocked {
		return errors.New("queue job is not the blocked job")
	}
	job := queue.jobs[0]
	if job.replaceAttempted && !job.replaceSettled {
		return errors.New("cannot safely reuse an uncertain replacement; inspect the printer and discard this job")
	}
	if job.print && job.attempted && !job.printAttempted {
		return errors.New("cannot safely reuse a transferred file after a failure; discard and re-upload it")
	}
	if job.attempted && job.transferSettled && !job.landed {
		return errors.New("the transfer already settled without a confirmed landing; discard and re-upload it")
	}
	if job.printAttempted && job.printID == "" && job.printCommandID != "" && m.events != nil {
		id, err := m.events.startedForCommand(job.printCommandID, job.deviceID, nonEmpty(job.landedPath, "usb/"+job.name))
		if err != nil {
			return err
		}
		job.printID = id
	}
	if (job.attempted && job.transferID == "") || (job.printAttempted && job.printID == "" && job.printOutcome == "") {
		return errors.New("this job has an unknown transfer or print outcome; discard it after inspecting the printer")
	}
	queue.blocked = false
	queue.jobs[0].status = "queued"
	queue.jobs[0].err = ""
	queue.jobs[0].retry = true
	if !queue.running {
		queue.running = true
		go m.runUploadQueue(deviceID, queue)
	}
	return nil
}

func (m *module) discardQueue(deviceID, queueID string) error {
	gate := m.printerOperation(deviceID)
	gate.admission.Lock()
	defer gate.admission.Unlock()
	m.queueMu.Lock()
	queue := m.queues[deviceID]
	if queue == nil || len(queue.jobs) == 0 || queue.jobs[0].id != queueID || !queue.blocked {
		m.queueMu.Unlock()
		return errors.New("queue job is not the blocked job")
	}
	job := queue.jobs[0]
	quarantined := (job.printAttempted && !job.printSettled && job.printOutcome == "") || (job.attempted && !job.transferSettled)
	if quarantined {
		gate.quarantine()
	}
	queue.jobs = queue.jobs[1:]
	queue.bytes -= job.size
	_, recoveryRequired := gate.unresolvedGeneration()
	queue.blocked = recoveryRequired && len(queue.jobs) > 0
	if queue.blocked {
		queue.jobs[0].status = "failed"
		queue.jobs[0].err = "previous operation is unresolved; inspect the printer, recover, then resume this job"
	}
	start := len(queue.jobs) > 0 && !queue.blocked && !queue.running
	if start {
		queue.running = true
	}
	m.queueMu.Unlock()

	if err := os.Remove(filepath.Join(m.dataDir(), "print", job.source)); err != nil && !errors.Is(err, os.ErrNotExist) {
		fmt.Fprintf(os.Stderr, "prusaraker: discarded upload %s but staged source cleanup failed: %v\n", job.id, err)
	}
	if start {
		go m.runUploadQueue(deviceID, queue)
	}
	return nil
}
