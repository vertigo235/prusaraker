package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
