package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tan90degrees/DataFlowCore/internal/meta"
	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

type Server struct {
	store         *meta.Store
	root          string
	upload        UploadConfig
	uploadRoot    string
	uploadMu      sync.Mutex
	uploads       map[string]int64
	origins       map[string]bool
	healthy       atomic.Bool
	lastReconcile atomic.Int64
	requests      [6]atomic.Uint64
	mux           *http.ServeMux
	management    chan struct{}
	workers       chan struct{}
}

func Root(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

func New(store *meta.Store, root string, upload UploadConfig, origins string) (*Server, error) {
	if upload.Concurrency < 1 || upload.Concurrency > 32 || upload.MaxBytes < 0 || upload.MaxBytes > 1<<40 || upload.MinFree < 0 || upload.MinFree > 1<<50 || upload.Timeout < time.Second {
		return nil, model.Invalid("invalid upload configuration")
	}
	base, err := model.UnderRoot(root, upload.Dir)
	if err != nil {
		return nil, err
	}
	if upload.MaxBytes != 0 {
		staging := filepath.Join(base, ".staging")
		if err = os.MkdirAll(staging, 0700); err != nil {
			return nil, err
		}
		entries, err := os.ReadDir(staging)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "upload-") {
				if err = os.RemoveAll(filepath.Join(staging, entry.Name())); err != nil {
					return nil, err
				}
			}
		}
	}
	s := &Server{store: store, root: root, upload: upload, uploadRoot: base, uploads: map[string]int64{}, origins: map[string]bool{}, mux: http.NewServeMux(), management: make(chan struct{}, 48), workers: make(chan struct{}, 32)}
	for _, origin := range strings.Split(origins, ",") {
		if origin = strings.TrimSpace(origin); origin != "" {
			s.origins[origin] = true
		}
	}
	s.healthy.Store(true)
	s.lastReconcile.Store(time.Now().Unix())
	s.routes()
	return s, nil
}

func (s *Server) Reconcile(ctx context.Context) error {
	interval := min(time.Second, model.Seconds(s.store.Lease()/4))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		check, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := s.store.Health(check)
		if err == nil {
			err = s.store.Reap(check)
		}
		cancel()
		if errors.Is(err, meta.ErrOwnershipLost) {
			return err
		}
		if err == nil {
			s.lastReconcile.Store(time.Now().Unix())
		}
		if s.healthy.Swap(err == nil) && err != nil {
			slog.Error("control reconciliation failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

var requestID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	counted := &statusWriter{ResponseWriter: w, status: 200}
	w = counted
	defer func() { s.requests[min(5, counted.status/100)].Add(1) }()
	id := r.Header.Get("X-Request-ID")
	if !requestID.MatchString(id) {
		id = model.ID()
	}
	w.Header().Set("X-Request-ID", id)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Vary", "Origin")
	if origin := r.Header.Get("Origin"); origin != "" {
		if !s.origins[origin] {
			failure(w, &model.Fault{Status: 403, Message: "browser origin is not allowed"})
			return
		}
		w.Header().Set("Access-Control-Allow-Origin", origin)
	}
	isWorker := strings.HasPrefix(r.URL.Path, "/v1/worker/")
	if r.Method == "OPTIONS" {
		method := r.Header.Get("Access-Control-Request-Method")
		if isWorker || r.Header.Get("Origin") == "" || !strings.HasPrefix(r.URL.Path, "/v1/") || (method != "GET" && method != "POST") {
			failure(w, &model.Fault{Status: 403, Message: "CORS preflight is not allowed"})
			return
		}
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key, X-Request-ID")
		w.Header().Set("Access-Control-Max-Age", "600")
		w.WriteHeader(204)
		return
	}
	if r.Method == "POST" && !s.healthy.Load() {
		failure(w, &model.Fault{Status: 503, Message: "controller is reconciling"})
		return
	}
	if strings.HasPrefix(r.URL.Path, "/v1/") || r.URL.Path == "/metrics" {
		limit := s.management
		if isWorker {
			limit = s.workers
		}
		select {
		case limit <- struct{}{}:
			defer func() { <-limit }()
		default:
			failure(w, &model.Fault{Status: 429, Message: "request capacity reached"})
			return
		}
	}
	s.mux.ServeHTTP(w, r)
}

func send(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}
func failure(w http.ResponseWriter, err error) {
	status := model.Status(err)
	msg := err.Error()
	var fault *model.Fault
	if status >= 500 && !errors.As(err, &fault) {
		slog.Error("control request failed", "error", err)
		msg = "service temporarily unavailable"
	}
	if status == 429 || status == 503 {
		w.Header().Set("Retry-After", "5")
	}
	body := model.Object{"error": msg}
	if status == 429 {
		body["code"] = "backpressure"
	}
	if status == 503 {
		body["code"] = "unavailable"
	}
	send(w, status, body)
}
func body(w http.ResponseWriter, r *http.Request, dst any) error {
	rc := http.NewResponseController(w)
	rc.SetReadDeadline(time.Now().Add(30 * time.Second))
	defer rc.SetReadDeadline(time.Time{})
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1_100_000))
	if err != nil {
		return model.Invalid("invalid or oversized body")
	}
	return model.Decode(data, dst)
}
func requestKey(r *http.Request) (string, error) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 200 {
		return "", model.Invalid("Idempotency-Key header is required (1..200 characters)")
	}
	return key, nil
}
func action[O any](mux *http.ServeMux, route string, fn func(*http.Request) (O, error)) {
	mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
		value, err := fn(r)
		if err != nil {
			failure(w, err)
			return
		}
		send(w, 200, value)
	})
}
func post[I, O any](mux *http.ServeMux, route string, fn func(*http.Request, I) (O, error)) {
	mux.HandleFunc("POST "+route, func(w http.ResponseWriter, r *http.Request) {
		var data I
		if err := body(w, r, &data); err != nil {
			failure(w, err)
			return
		}
		out, err := fn(r, data)
		if err != nil {
			failure(w, err)
			return
		}
		send(w, 200, out)
	})
}

func (s *Server) routes() {
	m := s.mux
	action(m, "GET /healthz", func(*http.Request) (model.Object, error) {
		return model.Object{"ok": true, "version": model.Version}, nil
	})
	action(m, "GET /version", func(*http.Request) (model.Object, error) {
		return model.Object{"ok": true, "version": model.Version, "runtime_version": model.RuntimeVersion, "runtime": model.Object{"language": "go", "version": runtime.Version(), "execution_model": "goroutines"}}, nil
	})
	action(m, "GET /readyz", func(r *http.Request) (model.Object, error) {
		if !s.healthy.Load() {
			return nil, &model.Fault{Status: 503, Message: "controller is reconciling"}
		}
		return model.Object{"ready": true}, s.store.Health(r.Context())
	})
	m.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		content, err := s.store.Metrics(r.Context())
		if err != nil {
			failure(w, err)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		io.WriteString(w, content)
		fmt.Fprintf(w, "dataflow_reconciliation_last_success_timestamp_seconds %d\n", s.lastReconcile.Load())
		for status := 2; status <= 5; status++ {
			fmt.Fprintf(w, "dataflow_http_requests_total{status=\"%dxx\"} %d\n", status, s.requests[status].Load())
		}
	})
	action(m, "GET /v1/overview", func(r *http.Request) (model.Object, error) { return s.store.Overview(r.Context()) })
	action(m, "GET /v1/control", s.state)
	post(m, "/v1/control", func(r *http.Request, data struct {
		Paused *bool `json:"paused"`
	}) (model.Object, error) {
		if data.Paused == nil {
			return nil, model.Invalid("paused must be a boolean")
		}
		s.uploadMu.Lock()
		err := s.store.Pause(r.Context(), *data.Paused)
		s.uploadMu.Unlock()
		if err != nil {
			return nil, err
		}
		return s.state(r)
	})
	action(m, "GET /v1/files/limits", func(*http.Request) (model.Object, error) {
		u := s.upload
		return model.Object{"enabled": u.MaxBytes > 0, "max_bytes": u.MaxBytes, "max_concurrent": u.Concurrency, "timeout_seconds": u.Timeout.Seconds(), "upload_dir": s.uploadRoot, "min_free_bytes": u.MinFree}, nil
	})
	action(m, "GET /v1/files", func(r *http.Request) (upload, error) {
		key, err := requestKey(r)
		if err != nil {
			return upload{}, err
		}
		return s.uploaded(key)
	})
	m.HandleFunc("POST /v1/files", func(w http.ResponseWriter, r *http.Request) {
		out, status, err := s.receive(w, r)
		if err != nil {
			failure(w, err)
			return
		}
		send(w, status, out)
	})
	post(m, "/v1/dags/validate", func(_ *http.Request, data json.RawMessage) (model.Object, error) {
		spec, err := model.Parse(data, false)
		if err != nil {
			return nil, err
		}
		layers, err := spec.Layers()
		return model.Object{"valid": true, "spec": spec.Public(), "layers": layers}, err
	})
	post(m, "/v1/tasks", func(r *http.Request, data json.RawMessage) (model.Object, error) {
		key, err := requestKey(r)
		if err != nil {
			return nil, err
		}
		spec, err := model.Parse(data, false)
		if err != nil {
			return nil, err
		}
		path, err := model.UnderRoot(s.root, spec.Input)
		if err != nil {
			return nil, err
		}
		digest, err := model.FileSHA(r.Context(), path)
		if errors.Is(err, os.ErrNotExist) {
			return nil, model.Invalid("input must be an existing shared file")
		}
		if err != nil {
			return nil, err
		}
		if spec.SHA != "" && spec.SHA != digest {
			return nil, model.Invalid("input checksum mismatch")
		}
		spec.SHA = digest
		return s.store.Submit(r.Context(), spec, key, "")
	})
	action(m, "GET /v1/tasks", func(r *http.Request) (model.Object, error) {
		q := r.URL.Query()
		summary := q.Get("summary") != "0"
		limit := 100
		if !summary {
			limit = 10
		}
		if value := q.Get("limit"); value != "" {
			var err error
			limit, err = strconv.Atoi(value)
			if err != nil {
				return nil, model.Invalid("invalid page size")
			}
		}
		return s.store.Tasks(r.Context(), limit, q.Get("cursor"), q.Get("state"), q.Get("pool"), summary)
	})
	post(m, "/v1/tasks/status", func(r *http.Request, data struct {
		IDs []string `json:"task_ids"`
	}) (model.Object, error) {
		return s.store.Statuses(r.Context(), data.IDs)
	})
	action(m, "GET /v1/tasks/{id}", func(r *http.Request) (model.Object, error) {
		return s.store.Get(r.Context(), r.PathValue("id"), r.URL.Query().Get("attempt"))
	})
	action(m, "GET /v1/tasks/{id}/events", func(r *http.Request) (model.Object, error) {
		v, e := s.store.Events(r.Context(), r.PathValue("id"))
		return model.Object{"events": v}, e
	})
	action(m, "POST /v1/tasks/{id}/cancel", func(r *http.Request) (model.Object, error) { return s.store.Cancel(r.Context(), r.PathValue("id")) })
	action(m, "POST /v1/tasks/{id}/retry", func(r *http.Request) (model.Object, error) {
		key, err := requestKey(r)
		if err != nil {
			return nil, err
		}
		return s.store.Retry(r.Context(), r.PathValue("id"), key)
	})
	action(m, "GET /v1/workers", func(r *http.Request) (model.Object, error) {
		v, e := s.store.Workers(r.Context())
		return model.Object{"workers": v}, e
	})
	action(m, "POST /v1/workers/{id}/drain", func(r *http.Request) (model.Object, error) { return s.store.Drain(r.Context(), r.PathValue("id")) })
	post(m, "/v1/worker/register", func(r *http.Request, v model.Registration) (model.Object, error) {
		return model.Object{"session_id": v.Session, "lease_seconds": s.store.Lease()}, s.store.Register(r.Context(), v)
	})
	post(m, "/v1/worker/pulse", func(r *http.Request, v meta.Pulse) (meta.PulseResult, error) { return s.store.Pulse(r.Context(), v) })
	post(m, "/v1/worker/heartbeat", func(r *http.Request, v struct {
		Session  string `json:"session_id"`
		Draining bool   `json:"draining"`
	}) (model.Object, error) {
		out, err := s.store.Pulse(r.Context(), meta.Pulse{Session: v.Session, Draining: v.Draining})
		return model.Object{"ok": true, "draining": out.Draining}, err
	})
	post(m, "/v1/worker/claim", func(r *http.Request, v struct {
		Session string `json:"session_id"`
		ID      string `json:"claim_id"`
	}) (model.Object, error) {
		a, err := s.store.Claim(r.Context(), v.Session, v.ID)
		return model.Object{"assignment": a}, err
	})
	post(m, "/v1/worker/renew", func(r *http.Request, v model.Renewal) (meta.Lease, error) { return s.store.Renew(r.Context(), v) })
	post(m, "/v1/worker/complete", func(r *http.Request, v model.Completion) (model.Object, error) {
		return s.store.Complete(r.Context(), v)
	})
}

func (s *Server) state(r *http.Request) (model.Object, error) {
	value, err := s.store.State(r.Context())
	if err != nil {
		return nil, err
	}
	s.uploadMu.Lock()
	value["active_uploads"] = len(s.uploads)
	value["quiescent"] = value["paused"] == true && len(s.uploads) == 0 && fmt.Sprint(value["active_attempts"]) == "0"
	value["reconciliation_last_success_at"] = s.lastReconcile.Load()
	s.uploadMu.Unlock()
	value["ownership_healthy"] = s.healthy.Load()
	return value, nil
}
