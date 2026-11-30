// Command prusaraker-proxy gives each Prusa Connect printer a stable
// host:port Moonraker address. It forwards the caller's X-Api-Key to the
// Prusaraker module, so the core still performs authentication and access
// checks.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"path"
	"strings"
	"sync"
	"syscall"
	"time"
)

const moduleNamespace = "com.github.aux.vertigo235.prusaraker"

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
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hasDotSegment(r.URL.Path) {
			http.Error(w, "invalid path", http.StatusBadRequest)
			return
		}
		proxy.ServeHTTP(w, r)
	}), nil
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
