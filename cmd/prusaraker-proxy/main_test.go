package main

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProxyForwardsMoonrakerPathAndCredentials(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/modules/test.ns/printer-1/server/info" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		if r.URL.RawQuery != "foo=bar" {
			t.Fatalf("query = %q", r.URL.RawQuery)
		}
		if got := r.Header.Get("X-Api-Key"); got != "secret" {
			t.Fatalf("X-Api-Key = %q", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()

	proxy, err := newProxy(upstream.URL, "test.ns", "printer-1")
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/server/info?foo=bar", nil)
	request.Header.Set("X-Api-Key", "secret")
	recorder := httptest.NewRecorder()
	proxy.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d", recorder.Code)
	}
}

func TestQueueHandoffRequestedByQuery(t *testing.T) {
	request := httptest.NewRequest(http.MethodPost, "/server/files/upload?"+queueHandoffQuery+"=1", nil)
	if !queueHandoffRequested(request) {
		t.Fatal("query handoff marker was not recognized")
	}
}

func TestPrintUploadWaitsForLandingAndAddsSimpleQueueEntry(t *testing.T) {
	var uploadSeen, queueSeen, handoffSeen bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/modules/test.ns/printer-1/server/files/upload":
			uploadSeen = true
			if r.Header.Get(queueHandoffHeader) != "1" {
				t.Fatalf("handoff header missing")
			}
			if r.URL.Query().Get(queueHandoffQuery) != "1" {
				t.Fatalf("handoff query missing: %q", r.URL.RawQuery)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"item":{"path":"benchy.gcode"},"print_queued":true,"queue_id":"q-1"}`))
		case "/api/v1/modules/test.ns/printer-1/server/files/queue":
			queueSeen = true
			_, _ = w.Write([]byte(`{"result":{"jobs":[],"blocked":false,"recovery_required":false}}`))
		case "/api/v1/modules/com.github.aux.prusa3d.simple-queue/printers/printer-1/entries":
			handoffSeen = true
			if r.Header.Get("X-Api-Key") != "secret" {
				t.Fatalf("handoff API key = %q", r.Header.Get("X-Api-Key"))
			}
			var body map[string]string
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if body["path"] != "usb/benchy.gcode" {
				t.Fatalf("handoff path = %q", body["path"])
			}
			w.WriteHeader(http.StatusCreated)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer upstream.Close()

	proxy, err := newProxy(upstream.URL, "test.ns", "printer-1")
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/server/files/upload", strings.NewReader("upload"))
	request.Header.Set("X-Api-Key", "secret")
	recorder := httptest.NewRecorder()
	proxy.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK || !uploadSeen || !queueSeen || !handoffSeen {
		t.Fatalf("status=%d upload=%v queue=%v handoff=%v body=%s", recorder.Code, uploadSeen, queueSeen, handoffSeen, recorder.Body.String())
	}
}

func TestProxyRejectsUploadAlreadyInSimpleQueue(t *testing.T) {
	var upstreamUpload bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/modules/com.github.aux.prusa3d.simple-queue/printers/printer-1":
			_, _ = w.Write([]byte(`{"entries":[{"path":"usb/benchy.gcode","state":"waiting"}]}`))
		case "/api/v1/modules/test.ns/printer-1/server/files/upload":
			upstreamUpload = true
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer upstream.Close()

	proxy, err := newProxy(upstream.URL, "test.ns", "printer-1")
	if err != nil {
		t.Fatal(err)
	}
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	if err = writer.WriteField("print", "true"); err != nil {
		t.Fatal(err)
	}
	part, err := writer.CreateFormFile("file", "benchy.gcode")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = part.Write([]byte("G1 X1"))
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/server/files/upload", &body)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request.Header.Set("X-Api-Key", "secret")
	recorder := httptest.NewRecorder()
	proxy.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusConflict || upstreamUpload {
		t.Fatalf("status=%d upstream_upload=%v body=%s", recorder.Code, upstreamUpload, recorder.Body.String())
	}
}

func TestProxyRejectsDotSegments(t *testing.T) {
	proxy, err := newProxy("http://127.0.0.1:1", "test.ns", "printer-1")
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	proxy.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/server/../secret", nil))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d", recorder.Code)
	}
}

func TestReadConfigDefaultsNamespace(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "config.json")
	body, err := json.Marshal(config{
		Upstream:  "http://127.0.0.1:8090",
		Listeners: []listener{{Address: ":8091", Printer: "printer-1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filename, body, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := readConfig(filename)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Namespace != moduleNamespace {
		t.Fatalf("namespace = %q", cfg.Namespace)
	}
}
