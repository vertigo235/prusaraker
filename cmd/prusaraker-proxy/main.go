// Command prusaraker-proxy gives each Prusa Connect printer a stable
// host:port Moonraker address. It forwards the caller's X-Api-Key to the
// Prusaraker module, so the core still performs authentication and access
// checks.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	moduleNamespace    = "com.github.aux.vertigo235.prusaraker"
	queueHandoffHeader = "X-PrusaRaker-Queue-Handoff"
	queueHandoffQuery  = "prusaraker_queue_handoff"
)

type config struct {
	Upstream  string     `json:"upstream"`
	Namespace string     `json:"namespace,omitempty"`
	Listeners []listener `json:"listeners"`
}

type listener struct {
	Address string `json:"address"`
	Printer string `json:"printer_id"`
}

func main() {
	configPath := flag.String("config", "config.json", "proxy configuration file")
	flag.Parse()

	cfg, err := readConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	if err = run(context.Background(), cfg); err != nil {
		log.Fatal(err)
	}
}

func readConfig(filename string) (config, error) {
	body, err := os.ReadFile(filename)
	if err != nil {
		return config{}, fmt.Errorf("read config: %w", err)
	}
	var cfg config
	if err = json.Unmarshal(body, &cfg); err != nil {
		return config{}, fmt.Errorf("parse config: %w", err)
	}
	if cfg.Upstream == "" {
		return config{}, errors.New("config.upstream is required")
	}
	if cfg.Namespace == "" {
		cfg.Namespace = moduleNamespace
	}
	if len(cfg.Listeners) == 0 {
		return config{}, errors.New("config.listeners must contain at least one listener")
	}
	for i, item := range cfg.Listeners {
		if item.Address == "" {
			return config{}, fmt.Errorf("listeners[%d].address is required", i)
		}
		if item.Printer == "" || strings.ContainsAny(item.Printer, "/?#%") {
			return config{}, fmt.Errorf("listeners[%d].printer_id is not a path segment", i)
		}
	}
	if _, err = url.ParseRequestURI(cfg.Upstream); err != nil {
		return config{}, fmt.Errorf("config.upstream is invalid: %w", err)
	}
	return cfg, nil
}

func run(ctx context.Context, cfg config) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	servers := make([]*http.Server, 0, len(cfg.Listeners))
	listeners := make([]net.Listener, 0, len(cfg.Listeners))
	var wg sync.WaitGroup
	for _, item := range cfg.Listeners {
		proxy, err := newProxy(cfg.Upstream, cfg.Namespace, item.Printer)
		if err != nil {
			return err
		}
		listener, err := net.Listen("tcp", item.Address)
		if err != nil {
			for _, opened := range listeners {
				_ = opened.Close()
			}
			return fmt.Errorf("listen on %s: %w", item.Address, err)
		}
		server := &http.Server{
			Addr:              item.Address,
			Handler:           proxy,
			ReadHeaderTimeout: 10 * time.Second,
			IdleTimeout:       2 * time.Minute,
		}
		servers = append(servers, server)
		listeners = append(listeners, listener)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("listener %s stopped: %v", item.Address, err)
			}
		}()
		log.Printf("%s -> %s/%s", item.Address, cfg.Upstream, item.Printer)
	}

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, server := range servers {
		_ = server.Shutdown(shutdownCtx)
	}
	wg.Wait()
	return nil
}

const (
	queuePollInterval   = 2 * time.Second
	queueHandoffTimeout = 24 * time.Hour
)

type queueStatusResponse struct {
	Result struct {
		RecoveryRequired bool `json:"recovery_required"`
		Blocked          bool `json:"blocked"`
		Jobs             []struct {
			QueueID string `json:"queue_id"`
			Status  string `json:"status"`
			Error   string `json:"error"`
		} `json:"jobs"`
	} `json:"result"`
}

type uploadResponse struct {
	Item struct {
		Path string `json:"path"`
	} `json:"item"`
	PrintQueued bool   `json:"print_queued"`
	QueueID     string `json:"queue_id"`
}

func queueHandoffRequested(r *http.Request) bool {
	return r != nil && (r.Header.Get(queueHandoffHeader) == "1" || r.URL.Query().Get(queueHandoffQuery) == "1")
}

func newProxy(upstream, namespace, printer string) (http.Handler, error) {
	target, err := url.Parse(upstream)
	if err != nil || target.Scheme == "" || target.Host == "" {
		return nil, fmt.Errorf("upstream must be an absolute URL: %q", upstream)
	}

	prefix := "/api/v1/modules/" + namespace + "/" + printer
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		http.Error(w, "prusaraker upstream unavailable", http.StatusBadGateway)
	}
	original := proxy.Director
	proxy.Director = func(r *http.Request) {
		if hasDotSegment(r.URL.Path) {
			return
		}
		incomingPath := r.URL.Path
		original(r)
		r.URL.Path = strings.TrimRight(target.Path, "/") + prefix + ensureLeadingSlash(incomingPath)
		r.URL.RawPath = ""
		if r.Method == http.MethodPost && incomingPath == "/server/files/upload" {
			r.Header.Set(queueHandoffHeader, "1")
			query := r.URL.Query()
			query.Set(queueHandoffQuery, "1")
			r.URL.RawQuery = query.Encode()
		}
	}
	proxy.ModifyResponse = func(response *http.Response) error {
		request := response.Request
		if request == nil || !queueHandoffRequested(request) || response.StatusCode < 200 || response.StatusCode >= 300 {
			return nil
		}
		body, err := io.ReadAll(response.Body)
		if err != nil {
			return err
		}
		_ = response.Body.Close()
		response.Body = io.NopCloser(bytes.NewReader(body))

		var upload uploadResponse
		if json.Unmarshal(body, &upload) != nil || !upload.PrintQueued {
			return nil
		}
		if upload.QueueID == "" || upload.Item.Path == "" {
			return replaceResponse(response, http.StatusBadGateway, "upload response did not identify the queued file")
		}
		filePath, err := queueFilePath(upload.Item.Path)
		if err != nil {
			return replaceResponse(response, http.StatusBadGateway, err.Error())
		}
		ctx, cancel := context.WithTimeout(context.Background(), queueHandoffTimeout)
		defer cancel()
		if err := waitAndHandoff(ctx, target, namespace, printer, request.Header.Get("X-Api-Key"), upload.QueueID, filePath); err != nil {
			return replaceResponse(response, http.StatusBadGateway, err.Error())
		}
		return nil
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hasDotSegment(r.URL.Path) {
			http.Error(w, "invalid path", http.StatusBadRequest)
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/server/files/upload" {
			cleanup, filename, _, err := spoolUpload(r)
			if err != nil {
				http.Error(w, "invalid upload: "+err.Error(), http.StatusBadRequest)
				return
			}
			if cleanup != nil {
				defer cleanup()
			}
			if filename != "" {
				queued, err := simpleQueueContains(r.Context(), target, printer, r.Header.Get("X-Api-Key"), filename)
				if err != nil {
					http.Error(w, "cannot verify the printer print queue: "+err.Error(), http.StatusBadGateway)
					return
				}
				if queued {
					http.Error(w, "the file is already in the printer print queue; remove or finish that queue entry before replacing it", http.StatusConflict)
					return
				}
			}
		}
		proxy.ServeHTTP(w, r)
	}), nil
}

func spoolUpload(r *http.Request) (func(), string, bool, error) {
	mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "multipart/form-data" || params["boundary"] == "" {
		return nil, "", false, nil
	}
	file, err := os.CreateTemp("", "prusaraker-upload-*")
	if err != nil {
		return nil, "", false, err
	}
	remove := func() {
		_ = file.Close()
		_ = os.Remove(file.Name())
	}
	if _, err = io.Copy(file, r.Body); err != nil {
		remove()
		return nil, "", false, err
	}
	if err = r.Body.Close(); err != nil {
		remove()
		return nil, "", false, err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		remove()
		return nil, "", false, err
	}

	reader := multipart.NewReader(file, params["boundary"])
	var filename string
	var printRequested bool
	for {
		part, nextErr := reader.NextPart()
		if nextErr == io.EOF {
			break
		}
		if nextErr != nil {
			remove()
			return nil, "", false, nextErr
		}
		switch part.FormName() {
		case "file":
			filename = path.Base(strings.ReplaceAll(part.FileName(), `\`, "/"))
		case "print":
			value, readErr := io.ReadAll(io.LimitReader(part, 64))
			if readErr != nil {
				part.Close()
				remove()
				return nil, "", false, readErr
			}
			printRequested = strings.EqualFold(strings.TrimSpace(string(value)), "true") || strings.TrimSpace(string(value)) == "1"
		}
		_ = part.Close()
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		remove()
		return nil, "", false, err
	}
	r.Body = file
	return remove, filename, printRequested, nil
}

func simpleQueueContains(ctx context.Context, target *url.URL, printer, apiKey, filename string) (bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, joinedURL(target, "/api/v1/modules/com.github.aux.prusa3d.simple-queue/printers/"+printer), nil)
	if err != nil {
		return false, err
	}
	request.Header.Set("Accept", "application/json")
	if apiKey != "" {
		request.Header.Set("X-Api-Key", apiKey)
	}
	response, err := (&http.Client{}).Do(request)
	if err != nil {
		return false, err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return false, fmt.Errorf("HTTP %d", response.StatusCode)
	}
	var view struct {
		Entries []struct {
			Path  string `json:"path"`
			State string `json:"state"`
		} `json:"entries"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&view); err != nil {
		return false, err
	}
	targetPath := "usb/" + filename
	for _, entry := range view.Entries {
		if entry.State != "" && strings.EqualFold(normalizeQueuePath(entry.Path), targetPath) {
			return true, nil
		}
	}
	return false, nil
}

func normalizeQueuePath(value string) string {
	value = strings.TrimPrefix(value, "/")
	if !strings.HasPrefix(value, "usb/") {
		value = "usb/" + value
	}
	return value
}

func queueFilePath(value string) (string, error) {
	value = strings.TrimPrefix(value, "/")
	if strings.HasPrefix(value, "usb/") {
		value = strings.TrimPrefix(value, "usb/")
	}
	if value == "" || path.Base(value) != value || value == "." || value == ".." {
		return "", fmt.Errorf("upload response returned an unsafe file path")
	}
	return "usb/" + value, nil
}

func waitAndHandoff(ctx context.Context, target *url.URL, namespace, printer, apiKey, queueID, filePath string) error {
	client := &http.Client{}
	queuePath := "/api/v1/modules/" + namespace + "/" + printer + "/server/files/queue"
	for {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, joinedURL(target, queuePath), nil)
		if err != nil {
			return err
		}
		request.Header.Set("Accept", "application/json")
		if apiKey != "" {
			request.Header.Set("X-Api-Key", apiKey)
		}
		response, err := client.Do(request)
		if err != nil {
			return fmt.Errorf("wait for upload queue: %w", err)
		}
		var status queueStatusResponse
		decodeErr := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&status)
		_ = response.Body.Close()
		if decodeErr != nil || response.StatusCode < 200 || response.StatusCode >= 300 {
			return fmt.Errorf("wait for upload queue: invalid status response")
		}
		found := false
		for _, job := range status.Result.Jobs {
			if job.QueueID != queueID {
				continue
			}
			found = true
			if job.Status == "failed" {
				return fmt.Errorf("upload failed: %s", nonEmpty(job.Error, "the printer rejected the file"))
			}
			break
		}
		if !found {
			if status.Result.RecoveryRequired || status.Result.Blocked {
				return errors.New("upload queue became blocked before the file was handed to the print queue")
			}
			break
		}
		timer := time.NewTimer(queuePollInterval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("wait for upload queue: %w", ctx.Err())
		}
	}

	body, err := json.Marshal(map[string]string{"path": filePath})
	if err != nil {
		return err
	}
	queuePath = "/api/v1/modules/com.github.aux.prusa3d.simple-queue/printers/" + printer + "/entries"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, joinedURL(target, queuePath), bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		request.Header.Set("X-Api-Key", apiKey)
	}
	response, err := client.Do(request)
	if err != nil {
		return fmt.Errorf("add landed file to print queue: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		detail, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("add landed file to print queue: HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(detail)))
	}
	return nil
}

func nonEmpty(value, fallback string) string {
	if strings.TrimSpace(value) != "" {
		return value
	}
	return fallback
}

func joinedURL(target *url.URL, suffix string) string {
	copy := *target
	copy.Path = strings.TrimRight(target.Path, "/") + suffix
	copy.RawPath = ""
	return copy.String()
}

func replaceResponse(response *http.Response, status int, message string) error {
	body, _ := json.Marshal(map[string]any{"error": map[string]string{"message": message}})
	response.StatusCode = status
	response.Status = fmt.Sprintf("%d %s", status, http.StatusText(status))
	response.Header.Set("Content-Type", "application/json")
	response.Header.Set("Content-Length", strconv.Itoa(len(body)))
	response.Body = io.NopCloser(bytes.NewReader(body))
	return nil
}

func ensureLeadingSlash(value string) string {
	if strings.HasPrefix(value, "/") {
		return value
	}
	return "/" + value
}

func hasDotSegment(value string) bool {
	for _, segment := range strings.Split(path.Clean(ensureLeadingSlash(value)), "/") {
		if segment == "." || segment == ".." {
			return true
		}
	}
	return strings.Contains(value, "..") && (strings.Contains(value, "/../") || strings.HasSuffix(value, "/.."))
}
