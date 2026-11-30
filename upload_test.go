package main

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadUploadUsesConnectTemporarySourcePath(t *testing.T) {
	data := t.TempDir()
	if err := os.MkdirAll(uploadDir(filepath.Join(data, "print")), 0o750); err != nil {
		t.Fatal(err)
	}
	body := strings.Join([]string{
		"--boundary",
		"Content-Disposition: form-data; name=\"file\"; filename=\"benchy.gcode\"",
		"Content-Type: application/octet-stream",
		"",
		"G1 X1",
		"--boundary--",
		"",
	}, "\r\n")
	request := httptest.NewRequest("POST", "/upload", strings.NewReader(body))
	request.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")

	got, err := (&module{data: data}).readUpload(request)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got.source, ".pcl-incoming/.upload-") {
		t.Fatalf("source = %q", got.source)
	}
	if err := os.Remove(filepath.Join(data, "print", got.source)); err != nil {
		t.Fatal(err)
	}
}

func TestReadUploadCleansStagedFileAfterLaterPartFails(t *testing.T) {
	data := t.TempDir()
	if err := os.MkdirAll(uploadDir(filepath.Join(data, "print")), 0o750); err != nil {
		t.Fatal(err)
	}
	body := strings.Join([]string{
		"--boundary",
		"Content-Disposition: form-data; name=\"file\"; filename=\"benchy.gcode\"",
		"Content-Type: application/octet-stream",
		"",
		"G1 X1",
		"--boundary",
		"Content-Disposition: form-data; name=\"root\"",
		"",
		"not-gcodes",
		"--boundary--",
		"",
	}, "\r\n")
	request := httptest.NewRequest("POST", "/upload", strings.NewReader(body))
	request.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")

	_, err := (&module{data: data}).readUpload(request)
	if err == nil {
		t.Fatal("readUpload accepted an invalid root")
	}
	entries, err := filepath.Glob(filepath.Join(data, "print", ".pcl-incoming", ".upload-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("staged files remain: %v", entries)
	}
}
