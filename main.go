// Command prusaraker exposes each Prusa Connect printer as a small Moonraker
// endpoint, so an unmodified OrcaSlicer can upload prints and read AMS lanes.
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prusa3d/prusa-connect/sdk/accessapi"
	"github.com/prusa3d/prusa-connect/sdk/connectorapi"
	"github.com/prusa3d/prusa-connect/sdk/deviceapi"
	"github.com/prusa3d/prusa-connect/sdk/extension"
	"github.com/prusa3d/prusa-connect/sdk/routesapi"
	"github.com/prusa3d/prusa-connect/sdk/wire"
	"github.com/prusa3d/prusa-connect/sdk/wirerpc"
)

const (
	name               = "prusaraker"
	release            = extension.Version("0.3.11")
	queueHandoffHeader = "X-PrusaRaker-Queue-Handoff"
	queueHandoffQuery  = "prusaraker_queue_handoff"
)

//go:embed openapi.json
var openAPI []byte

type Settings struct {
	FilamentIDs map[string]string `json:"filament_ids"`
}

type module struct {
	devices *deviceapi.Client
	access  *accessapi.Client
	events  *eventTracker
	ctx     context.Context

	mu            sync.RWMutex
	data          string
	filamentIDMap map[string]string

	queueMu        sync.Mutex
	queues         map[string]*printerQueue
	nextQueueID    uint64
	accessCodeMu   sync.Mutex

	operationMu sync.Mutex
	operations  map[string]*printerGate
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	line, err := (wire.Handshake{
		Protocol: wire.ProtocolMajor,
		MinMinor: wire.MinMinor,
		MaxMinor: wire.MaxMinor,
		Address:  wire.StdioAddress,
	}).Line()
	if err != nil {
		return fmt.Errorf("render handshake: %w", err)
	}
	if _, err = os.Stdout.WriteString(line); err != nil {
		return fmt.Errorf("write handshake: %w", err)
	}

	serves := wirerpc.Methods{}
	conn, err := wirerpc.NewConn(stdio{}, wirerpc.Options{Role: wirerpc.RoleChild, Methods: serves})
	if err != nil {
		return fmt.Errorf("build session: %w", err)
	}

	m := &module{
		devices: deviceapi.NewClient(conn),
		access:  accessapi.NewClient(conn),
		events:  newEventTracker(conn),
		ctx:     ctx,
	}
	m.events.onJobState = m.setPrinterActive
	m.events.onStreamLoss = m.markPrinterActivityUncertain
	maps.Copy(serves, m.methods())
	go m.events.run(ctx)
	fmt.Fprintf(os.Stderr, "%s %s is serving on stdio as pid %d\n", name, release, os.Getpid())

	if err = conn.Serve(ctx); err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}

func (m *module) methods() wirerpc.Methods {
	return wirerpc.Methods{
		wirerpc.MethodInfo: func(context.Context, wirerpc.Call) (any, error) {
			return routesapi.Describe(wirerpc.Info{
				Name: name, Version: release, Contract: wirerpc.Contract,
				Serves: []wirerpc.Method{wirerpc.MethodConfigure},
			}, openAPI)
		},
		wirerpc.MethodShutdown: func(context.Context, wirerpc.Call) (any, error) {
			return nil, nil
		},
		wirerpc.MethodConfigure: wirerpc.ConfigureGranted[Settings](func(_ context.Context, held Settings, grants wirerpc.Grants) error {
			if grants.Data == "" {
				return errors.New("prusaraker needs a data directory for uploaded files")
			}
			filamentIDMap, err := normalizeFilamentIDs(held.FilamentIDs)
			if err != nil {
				return fmt.Errorf("filament_ids: %w", err)
			}
			printDir := filepath.Join(grants.Data, "print")
			if err := os.MkdirAll(uploadDir(printDir), 0o750); err != nil {
				return fmt.Errorf("make print directory: %w", err)
			}
			if err := sweepUploads(uploadDir(printDir), 24*time.Hour); err != nil {
				return fmt.Errorf("clean staged uploads: %w", err)
			}
			m.mu.Lock()
			m.data = grants.Data
			m.filamentIDMap = filamentIDMap
			m.mu.Unlock()
			return nil
		}),
		routesapi.MethodServe: routesapi.Serve(m.routes()),
	}
}

func (m *module) routes() http.Handler {
	mux := http.NewServeMux()
	with := func(fn http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if routesapi.PrincipalOf(r) == "" {
				writeJSON(w, http.StatusUnauthorized, map[string]any{"error": map[string]any{
					"code": -1, "message": "an API credential is required",
				}})
				return
			}
			fn(w, r)
		}
	}

	mux.HandleFunc("GET /{printer}/server/info", with(m.serverInfo))
	mux.HandleFunc("GET /{printer}/server/files/roots", with(m.fileRoots))
	mux.HandleFunc("GET /{printer}/server/files/directory", with(m.fileDirectory))
	mux.HandleFunc("POST /{printer}/server/files/upload", with(m.upload))
	mux.HandleFunc("GET /{printer}/server/files/queue", with(m.queueStatus))
	mux.HandleFunc("POST /{printer}/server/files/queue/resume", with(m.resumeQueueRoute))
	mux.HandleFunc("POST /{printer}/server/files/queue/discard", with(m.discardQueueRoute))
	mux.HandleFunc("POST /{printer}/server/files/queue/recover", with(m.recoverDirectStartRoute))
	mux.HandleFunc("POST /{printer}/printer/print/start", with(m.startPrint))
	mux.HandleFunc("POST /{printer}/printer/gcode/script", with(m.gcodeScript))
	mux.HandleFunc("GET /{printer}/printer/objects/list", with(m.objectList))
	mux.HandleFunc("GET /{printer}/printer/objects/query", with(m.objectQuery))
	mux.HandleFunc("GET /{printer}/server/database/item", with(m.databaseItem))
	mux.HandleFunc("GET /{printer}/server/access_code", with(m.accessCodeRoute))
	mux.HandleFunc("POST /{printer}/server/access_code/rotate", with(m.rotateAccessCodeRoute))
	return mux
}

func (m *module) device(r *http.Request) (deviceapi.Device, error) {
	return m.devices.Get(r.Context(), deviceapi.GetParams{
		Principal: routesapi.PrincipalOf(r),
		ID:        r.PathValue("printer"),
	})
}

func (m *module) serverInfo(w http.ResponseWriter, r *http.Request) {
	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{
		"klippy_state":      moonrakerState(d),
		"machine_name":      d.Name,
		"hostname":          d.Name,
		"moonraker_version": string(release),
	}})
}

func (m *module) fileRoots(w http.ResponseWriter, r *http.Request) {
	if _, err := m.device(r); err != nil {
		writeDeviceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": []map[string]any{{
		"name": "gcodes", "permissions": "rw",
	}}})
}

func (m *module) fileDirectory(w http.ResponseWriter, r *http.Request) {
	if _, err := m.device(r); err != nil {
		writeDeviceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{
		"files": []any{}, "disk_usage": map[string]any{"free": int64(1 << 40)},
	}})
}

func (m *module) objectList(w http.ResponseWriter, r *http.Request) {
	if _, err := m.device(r); err != nil {
		writeDeviceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{
		"objects": []string{"print_stats", "virtual_sdcard", "extruder", "heater_bed", "fan", "toolhead", "display_status", "mmu"},
	}})
}

func (m *module) objectQuery(w http.ResponseWriter, r *http.Request) {
	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}
	status := objectStatus(d, r.URL.Query(), m.filamentIDs())
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{"status": status}})
}

func (m *module) databaseItem(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("namespace") != "lane_data" {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": map[string]any{
			"code": -32601, "message": "only lane_data is implemented",
		}})
		return
	}
	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{
		"namespace": "lane_data", "value": laneData(d, m.filamentIDs()),
	}})
}

func (m *module) accessCodeRoute(w http.ResponseWriter, r *http.Request) {
	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}
	if err := m.checkOperateAccess(r.Context(), routesapi.PrincipalOf(r), d.ID); err != nil {
		writeQueueAccessError(w, err)
		return
	}
	code, err := m.accessCodeFor(d.ID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": map[string]any{
			"code": -1, "message": "could not generate the access code",
		}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{"code": code}})
}

func (m *module) rotateAccessCodeRoute(w http.ResponseWriter, r *http.Request) {
	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}
	if err := m.checkOperateAccess(r.Context(), routesapi.PrincipalOf(r), d.ID); err != nil {
		writeQueueAccessError(w, err)
		return
	}
	code, err := m.rotateAccessCode(d.ID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": map[string]any{
			"code": -1, "message": "could not rotate the access code",
		}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{"code": code, "rotated": true}})
}

func queueHandoffRequested(r *http.Request) bool {
	return r.Header.Get(queueHandoffHeader) == "1" || r.URL.Query().Get(queueHandoffQuery) == "1"
}

func (m *module) upload(w http.ResponseWriter, r *http.Request) {
	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}

	principal := routesapi.PrincipalOf(r)
	accessCtx, accessCancel := context.WithTimeout(r.Context(), accessCheckTimeout)
	if err := m.checkUploadAccess(accessCtx, principal, d.ID); err != nil {
		accessCancel()
		writeQueueAccessError(w, err)
		return
	}
	accessCancel()

	upload, err := m.readUpload(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{
			"code": -32602, "message": err.Error(),
		}})
		return
	}
	removeSource := true
	defer func() {
		if removeSource {
			_ = os.Remove(filepath.Join(m.dataDir(), "print", upload.source))
		}
	}()

	accessCtx, accessCancel = context.WithTimeout(r.Context(), accessCheckTimeout)
	if err := m.checkUploadAccess(accessCtx, principal, d.ID); err != nil {
		accessCancel()
		writeQueueAccessError(w, err)
		return
	}
	accessCancel()
	if err := r.Context().Err(); err != nil {
		writeJSON(w, http.StatusRequestTimeout, map[string]any{"error": map[string]any{
			"code": -1, "message": "upload request ended before queue admission",
		}})
		return
	}

	receipt, err := m.enqueueUpload(r.Context(), uploadJob{
		deviceID:  d.ID,
		principal: principal,
		name:      upload.name,
		source:    upload.source,
		size:      upload.size,
		print:     upload.print,
		handoff:   upload.print && queueHandoffRequested(r),
	})
	if err != nil {
		status := http.StatusConflict
		if errors.Is(err, errQueueBlocked) {
			status = http.StatusServiceUnavailable
		} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusRequestTimeout
		}
		writeJSON(w, status, map[string]any{"error": map[string]any{
			"code": -1, "message": err.Error(),
		}})
		return
	}
	removeSource = false

	result := map[string]any{
		"item":           map[string]any{"path": upload.name},
		"print_started":  false,
		"print_queued":   upload.print,
		"queue_id":       receipt.id,
		"queue_position": receipt.position,
	}
	writeJSON(w, http.StatusAccepted, result)
}

func (m *module) queueStatus(w http.ResponseWriter, r *http.Request) {
	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": m.queueSnapshot(d.ID)})
}

func (m *module) resumeQueueRoute(w http.ResponseWriter, r *http.Request) {
	queueID, ok := queueIDBody(w, r)
	if !ok {
		return
	}
	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}
	if err := m.checkOperateAccess(r.Context(), routesapi.PrincipalOf(r), d.ID); err != nil {
		writeQueueAccessError(w, err)
		return
	}
	if err := m.resumeQueue(d.ID, queueID); err != nil {
		writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{
			"code": -1, "message": err.Error(),
		}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{"resumed": true}})
}

func (m *module) recoverDirectStartRoute(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ConfirmIdle bool `json:"confirm_idle"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body); err != nil || !body.ConfirmIdle {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{
			"code": -32602, "message": "confirm_idle is required after inspecting the printer",
		}})
		return
	}
	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}
	if err := m.checkOperateAccess(r.Context(), routesapi.PrincipalOf(r), d.ID); err != nil {
		writeQueueAccessError(w, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), rpcTimeout+recoveryCheckDelay+rpcTimeout)
	defer cancel()
	if err := m.recoverDirectStart(ctx, d.ID); err != nil {
		writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{
			"code": -1, "message": err.Error(),
		}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{"recovered": true}})
}

func (m *module) discardQueueRoute(w http.ResponseWriter, r *http.Request) {
	queueID, ok := queueIDBody(w, r)
	if !ok {
		return
	}
	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}
	if err := m.checkOperateAccess(r.Context(), routesapi.PrincipalOf(r), d.ID); err != nil {
		writeQueueAccessError(w, err)
		return
	}
	if err := m.discardQueue(d.ID, queueID); err != nil {
		writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{
			"code": -1, "message": err.Error(),
		}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{"discarded": true}})
}

func queueIDBody(w http.ResponseWriter, r *http.Request) (string, bool) {
	var body struct {
		QueueID string `json:"queue_id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body); err != nil || strings.TrimSpace(body.QueueID) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{
			"code": -32602, "message": "queue_id is required",
		}})
		return "", false
	}
	return strings.TrimSpace(body.QueueID), true
}

func (m *module) gcodeScript(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Script string `json:"script"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&body); err != nil || strings.TrimSpace(body.Script) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{
			"code": -32602, "message": "invalid g-code script",
		}})
		return
	}

	script := strings.TrimSpace(body.Script)
	if strings.HasPrefix(strings.ToUpper(script), "SDCARD_PRINT_FILE") {
		filename, ok := sdcardPrintFilename(script)
		if !ok {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{
				"code": -32602, "message": "invalid SDCARD_PRINT_FILE command",
			}})
			return
		}

		d, err := m.device(r)
		if err != nil {
			writeDeviceError(w, err)
			return
		}
		startCtx, startCancel := context.WithTimeout(r.Context(), rpcTimeout)
		defer startCancel()
		op, reservation, coverageID, reserveErr := m.reserveDirectStart(startCtx, d.ID)
		if reserveErr != nil {
			writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{
				"code": -1, "message": reserveErr.Error(),
			}})
			return
		}
		if err := op.lockContext(startCtx); err != nil {
			op.clearStarting(reservation)
			writeDeviceError(w, err)
			return
		}
		defer op.unlock()
		if err := startCtx.Err(); err != nil {
			op.clearStarting(reservation)
			writeDeviceError(w, err)
			return
		}
		if !op.ownsReservation(reservation) || !m.events.coverageCurrent(coverageID) {
			op.clearStarting(reservation)
			writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{"code": -1, "message": "printer ownership or event coverage changed before print start"}})
			return
		}
		releaseDispatch, ok := m.events.beginDispatch(coverageID)
		if !ok {
			op.clearDispatch(reservation)
			writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{"code": -1, "message": "event coverage changed before print start"}})
			return
		}
		defer releaseDispatch()
		if startCtx.Err() != nil || !op.beginDispatch(reservation) {
			op.clearStarting(reservation)
			writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{"code": -1, "message": "print start expired or printer became active"}})
			return
		}
		started, printErr := m.devices.Print(startCtx, deviceapi.PrintParams{
			Principal: routesapi.PrincipalOf(r), ID: d.ID, Path: "usb/" + filename,
		})
		op.finishDispatch(reservation)
		if printErr != nil {
			if definiteStartError(printErr) {
				op.clearDispatch(reservation)
			}
			writeDeviceError(w, printErr)
			return
		}
		m.trackDirectPrint(d.ID, started.CommandID, reservation, "usb/"+filename)
		writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{}})
		return
	}

	verb := "core.command.send_gcode"
	args := map[string]string{"gcode": script}
	switch strings.ToUpper(script) {
	case "PAUSE":
		verb = "core.command.pause_print"
		args = nil
	case "RESUME":
		verb = "core.command.resume_print"
		args = nil
	case "CANCEL_PRINT", "STOP":
		verb = "core.command.stop_print"
		args = nil
	}

	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}
	m24 := isM24Script(script)
	startCtx, startCancel := context.WithTimeout(r.Context(), rpcTimeout)
	defer startCancel()
	var op *printerGate
	var reservation, coverageID uint64
	if m24 {
		var reserveErr error
		op, reservation, coverageID, reserveErr = m.reserveDirectStart(startCtx, d.ID)
		if reserveErr != nil {
			writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{
				"code": -1, "message": reserveErr.Error(),
			}})
			return
		}
		if err := op.lockContext(startCtx); err != nil {
			op.clearStarting(reservation)
			writeDeviceError(w, err)
			return
		}
		defer op.unlock()
		if err := startCtx.Err(); err != nil {
			op.clearStarting(reservation)
			writeDeviceError(w, err)
			return
		}
		if !op.ownsReservation(reservation) || !m.events.coverageCurrent(coverageID) {
			op.clearStarting(reservation)
			writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{"code": -1, "message": "printer ownership or event coverage changed before command"}})
			return
		}
		releaseDispatch, ok := m.events.beginDispatch(coverageID)
		if !ok {
			op.clearDispatch(reservation)
			writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{"code": -1, "message": "event coverage changed before command"}})
			return
		}
		defer releaseDispatch()
		if startCtx.Err() != nil || !op.beginDispatch(reservation) {
			op.clearStarting(reservation)
			writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{"code": -1, "message": "command expired or printer became active"}})
			return
		}
	}
	result, err := m.devices.Command(startCtx, deviceapi.CommandParams{
		Principal: routesapi.PrincipalOf(r), ID: d.ID, Verb: verb, Args: args,
	})
	if op != nil {
		op.finishDispatch(reservation)
	}
	if err != nil {
		if op != nil {
			if definiteStartError(err) {
				op.clearDispatch(reservation)
			}
		}
		writeDeviceError(w, err)
		return
	}
	if !result.OK {
		if op != nil {
			op.clearDispatch(reservation)
		}
		writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{
			"code": -1, "message": nonEmpty(result.MachineReason, "printer refused the command"),
		}})
		return
	}
	// M24 has no returned command ID; explicit recovery must release its fence.
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{}})
}

func isM24Script(script string) bool {
	fields := strings.Fields(script)
	if len(fields) == 0 {
		return false
	}
	word := fields[0]
	if len(word) < 2 || (word[0] != 'M' && word[0] != 'm') {
		return false
	}
	i := 1
	for i < len(word) && word[i] >= '0' && word[i] <= '9' {
		i++
	}
	return strings.EqualFold(word[:i], "M24")
}

func sdcardPrintFilename(script string) (string, bool) {
	const command = "SDCARD_PRINT_FILE"
	if len(script) < len(command) || !strings.EqualFold(script[:len(command)], command) {
		return "", false
	}
	rawRest := script[len(command):]
	if rawRest == "" || strings.ContainsAny(rawRest, "\r\n") || (rawRest[0] != ' ' && rawRest[0] != '\t') {
		return "", false
	}
	rest := strings.TrimSpace(rawRest)
	const argument = "FILENAME="
	if len(rest) < len(argument) || !strings.EqualFold(rest[:len(argument)], argument) {
		return "", false
	}
	quoted := strings.TrimSpace(rest[len(argument):])
	if len(quoted) < 2 || quoted[0] != '"' || quoted[len(quoted)-1] != '"' || strings.Contains(quoted[1:len(quoted)-1], "\"") {
		return "", false
	}
	filename, err := strictFilename(quoted[1 : len(quoted)-1])
	return filename, err == nil
}

func (m *module) startPrint(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Filename string `json:"filename"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{
			"code": -32602, "message": "invalid JSON body",
		}})
		return
	}
	filename, err := strictFilename(body.Filename)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{
			"code": -32602, "message": err.Error(),
		}})
		return
	}
	d, err := m.device(r)
	if err != nil {
		writeDeviceError(w, err)
		return
	}
	startCtx, startCancel := context.WithTimeout(r.Context(), rpcTimeout)
	defer startCancel()
	op, reservation, coverageID, reserveErr := m.reserveDirectStart(startCtx, d.ID)
	if reserveErr != nil {
		writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{
			"code": -1, "message": reserveErr.Error(),
		}})
		return
	}
	if err := op.lockContext(startCtx); err != nil {
		op.clearStarting(reservation)
		writeDeviceError(w, err)
		return
	}
	defer op.unlock()
	if err := startCtx.Err(); err != nil {
		op.clearStarting(reservation)
		writeDeviceError(w, err)
		return
	}
	if !op.ownsReservation(reservation) || !m.events.coverageCurrent(coverageID) {
		op.clearStarting(reservation)
		writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{"code": -1, "message": "printer ownership or event coverage changed before print start"}})
		return
	}
	releaseDispatch, ok := m.events.beginDispatch(coverageID)
	if !ok {
		op.clearDispatch(reservation)
		writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{"code": -1, "message": "event coverage changed before print start"}})
		return
	}
	defer releaseDispatch()
	if startCtx.Err() != nil || !op.beginDispatch(reservation) {
		op.clearStarting(reservation)
		writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]any{"code": -1, "message": "print start expired or printer became active"}})
		return
	}
	started, printErr := m.devices.Print(startCtx, deviceapi.PrintParams{
		Principal: routesapi.PrincipalOf(r), ID: d.ID, Path: "usb/" + filename,
	})
	op.finishDispatch(reservation)
	if printErr != nil {
		if definiteStartError(printErr) {
			op.clearDispatch(reservation)
		}
		writeDeviceError(w, printErr)
		return
	}
	m.trackDirectPrint(d.ID, started.CommandID, reservation, "usb/"+filename)
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{}})
}

type uploadFile struct {
	name   string
	source string
	size   int64
	print  bool
}

func (m *module) readUpload(r *http.Request) (uploadFile, error) {
	reader, closeReader, err := m.uploadReader(r)
	if err != nil {
		return uploadFile{}, err
	}
	if closeReader != nil {
		defer closeReader()
	}

	mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "multipart/form-data" || params["boundary"] == "" {
		return uploadFile{}, errors.New("upload is not multipart/form-data")
	}

	multipartReader := multipart.NewReader(reader, params["boundary"])
	var out uploadFile
	handedOff := false
	defer func() {
		if !handedOff && out.source != "" {
			_ = os.Remove(filepath.Join(m.dataDir(), "print", out.source))
		}
	}()
	for {
		part, nextErr := multipartReader.NextPart()
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			return uploadFile{}, fmt.Errorf("read multipart upload: %w", nextErr)
		}

		switch part.FormName() {
		case "file":
			if out.source != "" {
				part.Close()
				return uploadFile{}, errors.New("upload contains two files")
			}
			filename, nameErr := safeFilename(part.FileName())
			if nameErr != nil {
				part.Close()
				return uploadFile{}, nameErr
			}
			file, createErr := os.CreateTemp(uploadDir(filepath.Join(m.dataDir(), "print")), ".upload-*")
			if createErr != nil {
				part.Close()
				return uploadFile{}, fmt.Errorf("create upload: %w", createErr)
			}
			_, copyErr := io.Copy(file, part)
			closeErr := file.Close()
			part.Close()
			if copyErr != nil {
				_ = os.Remove(file.Name())
				return uploadFile{}, fmt.Errorf("save upload: %w", copyErr)
			}
			if closeErr != nil {
				_ = os.Remove(file.Name())
				return uploadFile{}, fmt.Errorf("close upload: %w", closeErr)
			}
			info, statErr := os.Stat(file.Name())
			if statErr != nil {
				_ = os.Remove(file.Name())
				return uploadFile{}, fmt.Errorf("stat upload: %w", statErr)
			}
			out.name = filename
			out.size = info.Size()
			// Prusa Connect's UI recognizes this path as a temporary source and
			// falls back to the thumbnail read from the printer after the transfer.
			out.source = filepath.ToSlash(filepath.Join(".pcl-incoming", filepath.Base(file.Name())))
		case "root":
			value, readErr := io.ReadAll(io.LimitReader(part, 4096))
			part.Close()
			if readErr != nil {
				return uploadFile{}, readErr
			}
			if root := strings.TrimSpace(string(value)); root != "" && root != "gcodes" {
				return uploadFile{}, errors.New("only the gcodes root is supported")
			}
		case "path":
			value, readErr := io.ReadAll(io.LimitReader(part, 4097))
			part.Close()
			if readErr != nil {
				return uploadFile{}, readErr
			}
			if len(value) > 4096 || strings.TrimSpace(string(value)) != "" {
				return uploadFile{}, errors.New("only USB-root uploads are supported")
			}
		case "print":
			value, readErr := io.ReadAll(io.LimitReader(part, 4096))
			part.Close()
			if readErr != nil {
				return uploadFile{}, readErr
			}
			out.print = truthy(string(value))
		default:
			part.Close()
		}
	}
	if out.source == "" {
		return uploadFile{}, errors.New("upload contains no file")
	}
	handedOff = true
	return out, nil
}

func (m *module) uploadReader(r *http.Request) (io.Reader, func() error, error) {
	bodyFile := routesapi.BodyFileOf(r)
	if bodyFile == "" {
		return r.Body, nil, nil
	}
	if !filepath.IsLocal(filepath.FromSlash(bodyFile)) {
		return nil, nil, errors.New("staged upload path is invalid")
	}
	file, err := os.Open(filepath.Join(m.dataDir(), filepath.FromSlash(bodyFile)))
	if err != nil {
		return nil, nil, fmt.Errorf("open staged upload: %w", err)
	}
	return file, file.Close, nil
}

func uploadDir(printDir string) string {
	return filepath.Join(printDir, ".pcl-incoming")
}

func sweepUploads(dir string, maxAge time.Duration) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	cutoff := time.Now().Add(-maxAge)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), ".upload-") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.ModTime().Before(cutoff) {
			if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *module) dataDir() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.data
}

func laneData(d deviceapi.Device, filamentIDMap map[string]string) map[string]any {
	lanes := laneList(d)
	out := make(map[string]any, len(lanes))
	for _, lane := range lanes {
		out["lane"+strconv.Itoa(lane.index)] = lane.value(filamentIDMap)
	}
	return out
}

type lane struct {
	index int
	tool  *connectorapi.Tool
}

func (l lane) value(filamentIDMap map[string]string) map[string]any {
	material := ""
	color := ""
	if l.tool != nil && l.tool.Material != nil {
		material = *l.tool.Material
	}
	if material == "" && l.tool != nil && l.tool.Reported != nil {
		material = l.tool.Reported.Type
	}
	if l.tool != nil && l.tool.Reported != nil {
		color = l.tool.Reported.ColorRGBA
	}
	out := map[string]any{"lane": strconv.Itoa(l.index), "material": material}
	if material != "" {
		if filamentID, ok := filamentIDMap[strings.ToLower(strings.TrimSpace(material))]; ok && filamentID != "" {
			out["filament_id"] = filamentID
		}
	}
	if color != "" {
		out["color"] = color
	}
	if l.tool != nil && l.tool.Reported != nil {
		for key, value := range l.tool.Reported.Properties {
			switch key {
			case "min_print_temperature":
				out["nozzle_temp"] = int(value)
			case "min_bed_temperature":
				out["bed_temp"] = int(value)
			}
		}
	}
	return out
}

func normalizeFilamentIDs(raw map[string]string) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(raw))
	for key, value := range raw {
		material := strings.TrimSpace(key)
		filamentID := strings.TrimSpace(value)
		if material == "" {
			return nil, errors.New("material names cannot be empty")
		}
		if filamentID == "" {
			return nil, fmt.Errorf("%s: filament ID is required", material)
		}
		normalized := strings.ToLower(material)
		if previous, ok := out[normalized]; ok && previous != filamentID {
			return nil, fmt.Errorf("%s has conflicting filament IDs", material)
		}
		out[normalized] = filamentID
	}
	return out, nil
}

func (m *module) filamentIDs() map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.filamentIDMap
}

func laneList(d deviceapi.Device) []lane {
	tree := connectorapi.ReadTools(d.State)
	var tools []*connectorapi.Tool
	for _, head := range tree.Heads() {
		if slots := tree.Slots(head); len(slots) > 0 {
			for _, slot := range slots {
				tools = append(tools, tree.Tool(slot))
			}
			continue
		}
		if tool := tree.Tool(head); tool != nil && tool.Material != nil {
			tools = append(tools, tool)
		}
	}
	out := make([]lane, len(tools))
	for i, tool := range tools {
		out[i] = lane{index: i, tool: tool}
	}
	return out
}

func objectStatus(d deviceapi.Device, query map[string][]string, filamentIDMap map[string]string) map[string]any {
	state := printState(d)
	if len(query) == 0 {
		query = map[string][]string{"print_stats": nil, "virtual_sdcard": nil, "extruder": nil, "heater_bed": nil}
	}
	status := map[string]any{}
	for object := range query {
		switch object {
		case "print_stats":
			stats := map[string]any{"state": state}
			if path, ok := textAt(d.State, "/job/path"); ok {
				stats["filename"] = filepath.Base(path)
			}
			if progress, ok := numberAt(d.State, "/job/progress"); ok {
				stats["total_duration"] = progress
			}
			status[object] = stats
		case "virtual_sdcard":
			progress, _ := numberAt(d.State, "/job/progress")
			status[object] = map[string]any{"progress": progress / 100, "is_active": state == "printing" || state == "paused"}
		case "extruder":
			entry := map[string]any{}
			if value, ok := numberAt(d.State, "/tools/0/nozzle_temp"); ok {
				entry["temperature"] = value
			}
			if value, ok := numberAt(d.State, "/tools/0/nozzle_target_temp"); ok {
				entry["target"] = value
			}
			status[object] = entry
		case "heater_bed":
			entry := map[string]any{}
			if value, ok := numberAt(d.State, "/temperature/bed"); ok {
				entry["temperature"] = value
			}
			if value, ok := numberAt(d.State, "/temperature/bed_target"); ok {
				entry["target"] = value
			}
			status[object] = entry
		case "display_status":
			progress, _ := numberAt(d.State, "/job/progress")
			status[object] = map[string]any{"progress": progress / 100}
		case "mmu":
			lanes := laneList(d)
			materials := make([]string, len(lanes))
			colors := make([]string, len(lanes))
			gateStatus := make([]int, len(lanes))
			for i, lane := range lanes {
				value := lane.value(filamentIDMap)
				materials[i], _ = value["material"].(string)
				colors[i], _ = value["color"].(string)
				if materials[i] != "" {
					gateStatus[i] = 1
				}
			}
			status[object] = map[string]any{"num_gates": len(lanes), "gate_status": gateStatus, "gate_material": materials, "gate_color": colors}
		}
	}
	return status
}

func moonrakerState(d deviceapi.Device) string {
	if !d.Connected {
		return "disconnected"
	}
	switch strings.ToUpper(stateValue(d)) {
	case "PRINTING":
		return "ready"
	case "PAUSED":
		return "ready"
	case "ERROR", "ATTENTION":
		return "error"
	case "STARTUP":
		return "startup"
	case "SHUTDOWN":
		return "shutdown"
	default:
		return "ready"
	}
}

func printState(d deviceapi.Device) string {
	switch strings.ToUpper(stateValue(d)) {
	case "PRINTING":
		return "printing"
	case "PAUSED":
		return "paused"
	case "FINISHED", "COMPLETE":
		return "complete"
	case "ERROR", "ATTENTION":
		return "error"
	default:
		return "standby"
	}
}

func stateValue(d deviceapi.Device) string {
	if value, ok := textAt(d.State, "/job/state"); ok {
		return value
	}
	if value, ok := textAt(d.State, "/state"); ok {
		return value
	}
	return ""
}

func textAt(state map[string]json.RawMessage, key string) (string, bool) {
	var value string
	raw, ok := state[key]
	if !ok || json.Unmarshal(raw, &value) != nil {
		return "", false
	}
	return value, true
}

func numberAt(state map[string]json.RawMessage, key string) (float64, bool) {
	var value float64
	raw, ok := state[key]
	if !ok || json.Unmarshal(raw, &value) != nil {
		return 0, false
	}
	return value, true
}

func safeFilename(name string) (string, error) {
	name = filepath.Base(strings.ReplaceAll(name, "\\", "/"))
	if name == "" || name == "." || name == ".." || strings.Contains(name, "/") || strings.TrimSpace(name) != name || name[0] == '.' || name[0] == ' ' || len([]byte(name)) > 245 || strings.IndexFunc(name, func(r rune) bool {
		return r < 0x20 || r == 0x7f || strings.ContainsRune("\"#;*", r)
	}) >= 0 {
		return "", errors.New("file name is invalid")
	}
	return name, nil
}

func strictFilename(name string) (string, error) {
	normalized := strings.ReplaceAll(name, "\\", "/")
	if normalized == "" || len([]byte(normalized)) > 245 || strings.TrimSpace(normalized) != normalized || strings.Contains(normalized, "/") || normalized == "." || normalized == ".." || normalized[0] == '.' || normalized[0] == ' ' || strings.IndexFunc(normalized, func(r rune) bool {
		return r < 0x20 || r == 0x7f || strings.ContainsRune("\"#;*", r)
	}) >= 0 {
		return "", errors.New("file name must be a plain USB-root filename")
	}
	return normalized, nil
}

func truthy(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func nonEmpty(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

func writeDeviceError(w http.ResponseWriter, err error) {
	status := http.StatusServiceUnavailable
	if errors.Is(err, deviceapi.ErrNoDevice) || errors.Is(err, deviceapi.ErrNoFile) {
		status = http.StatusNotFound
	}
	writeJSON(w, status, map[string]any{"error": map[string]any{
		"code": -1, "message": err.Error(),
	}})
}

func writeQueueAccessError(w http.ResponseWriter, err error) {
	status := http.StatusServiceUnavailable
	if errors.Is(err, errQueuePermission) {
		status = http.StatusForbidden
	}
	writeJSON(w, status, map[string]any{"error": map[string]any{
		"code": -1, "message": err.Error(),
	}})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

type stdio struct{}

func (stdio) Read(p []byte) (int, error)  { return os.Stdin.Read(p) }
func (stdio) Write(p []byte) (int, error) { return os.Stdout.Write(p) }
func (stdio) Close() error                { return os.Stdin.Close() }
