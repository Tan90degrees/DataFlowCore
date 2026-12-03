package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Tan90degrees/DataFlowCore/internal/client"
	"github.com/Tan90degrees/DataFlowCore/internal/control"
	"github.com/Tan90degrees/DataFlowCore/internal/executor"
	"github.com/Tan90degrees/DataFlowCore/internal/meta"
	"github.com/Tan90degrees/DataFlowCore/internal/model"
	"github.com/Tan90degrees/DataFlowCore/internal/worker"
	"golang.org/x/sync/semaphore"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("dataflow", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: dataflow control|worker|submit|get|list|wait|cancel|retry|events|workers|drain|doctor|probe|migrate")
	}
	command, args := args[0], args[1:]
	f := flag.NewFlagSet(command, flag.ContinueOnError)
	switch command {
	case "control":
		dsn := f.String("dsn", env("DATAFLOW_DATABASE_URL", "sqlite:///dataflow.db"), "metadata database")
		host := f.String("host", "127.0.0.1", "listen address")
		port := f.Int("port", 8080, "listen port")
		dir := f.String("data-root", env("DATAFLOW_DATA_ROOT", "."), "shared filesystem root")
		lease := f.Float64("lease", 30, "attempt lease in seconds")
		capacity := f.Int("max-unfinished", envInt("DATAFLOW_MAX_UNFINISHED", 10000), "maximum unfinished tasks (0 disables limit)")
		upload := f.String("upload-dir", env("DATAFLOW_UPLOAD_DIR", "uploads"), "upload directory under data-root")
		uploadLimit := f.Int64("upload-max-bytes", int64(envInt("DATAFLOW_UPLOAD_MAX_BYTES", 256<<20)), "maximum size per upload")
		uploadSlots := f.Int("upload-concurrency", envInt("DATAFLOW_UPLOAD_CONCURRENCY", 4), "concurrent uploads")
		uploadTimeout := f.Int("upload-timeout", envInt("DATAFLOW_UPLOAD_TIMEOUT", 300), "upload timeout in seconds")
		uploadFree := f.Int64("upload-min-free-bytes", int64(envInt("DATAFLOW_UPLOAD_MIN_FREE_BYTES", 64<<20)), "shared storage headroom")
		origins := f.String("cors-origins", env("DATAFLOW_CORS_ORIGINS", ""), "comma-separated origins")
		dbTimeout := f.Int("db-timeout-ms", envInt("DATAFLOW_DB_TIMEOUT_MS", 5000), "database timeout in milliseconds")
		if err := f.Parse(args); err != nil {
			return err
		}
		if *dbTimeout < 100 || *dbTimeout > 600000 {
			return model.Invalid("invalid db-timeout-ms")
		}
		root, err := control.Root(*dir)
		if err != nil {
			return err
		}
		startup, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		db, err := meta.Open(startup, *dsn, *lease, *capacity, time.Duration(*dbTimeout)*time.Millisecond)
		if err != nil {
			return err
		}
		defer db.Close()
		app, err := control.New(db, root, control.UploadConfig{Dir: *upload, MaxBytes: *uploadLimit, MinFree: *uploadFree, Concurrency: *uploadSlots, Timeout: time.Duration(*uploadTimeout) * time.Second}, *origins)
		if err != nil {
			return err
		}
		lifecycle, stop := context.WithCancelCause(ctx)
		defer stop(nil)
		go func() {
			if err := app.Reconcile(lifecycle); err != nil {
				stop(err)
			}
		}()
		if err = serve(lifecycle, net.JoinHostPort(*host, strconv.Itoa(*port)), app); err != nil {
			return err
		}
		return context.Cause(lifecycle)
	case "worker":
		address := f.String("url", env("DATAFLOW_URL", "http://127.0.0.1:8080"), "controller URL")
		dir := f.String("data-root", env("DATAFLOW_DATA_ROOT", "."), "shared filesystem root")
		slots := f.String("slots", "auto", "maximum files in flight (auto uses CPU)")
		cpu := f.Int("cpu", 2, "worker CPU cores")
		memory := f.Int("memory-mb", 1024, "worker memory admission budget in MiB")
		pool := f.String("pool", "default", "task pool")
		version := f.String("runtime-version", model.RuntimeVersion, "operator bundle version")
		interval := f.Float64("interval", 2, "pulse interval in seconds")
		grace := f.Float64("stop-grace", 5, "maximum time for an expired/cancelled operator to exit")
		ioWidth := f.Int("io-concurrency", 32, "concurrent I/O operators")
		ocr := f.Int("ocr-concurrency", 16, "concurrent OCR requests across this worker")
		embed := f.Int("embedding-concurrency", 4, "concurrent embedding requests across this worker")
		aging := f.Float64("resource-aging-seconds", 2, "backfill protection threshold in seconds")
		pdf := f.String("pdfium-library", env("DATAFLOW_PDFIUM_LIBRARY", "libpdfium.so"), "native PDFium shared library")
		health := f.String("health-addr", env("DATAFLOW_WORKER_HEALTH_ADDR", ""), "optional worker probe address")
		if err := f.Parse(args); err != nil {
			return err
		}
		n := min(*cpu, 256)
		if *slots != "auto" {
			var err error
			n, err = strconv.Atoi(*slots)
			if err != nil {
				return model.Invalid("invalid slots")
			}
		}
		root, err := control.Root(*dir)
		if err != nil {
			return err
		}
		if *ioWidth < 1 || *ocr < 1 || *embed < 1 || *aging < 0 || *ocr > 1024 || *embed > 1024 || *ioWidth > 1024 {
			return model.Invalid("invalid worker I/O limits")
		}
		host, err := os.Hostname()
		if err != nil {
			return err
		}
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.Proxy = nil
		transport.MaxIdleConns = 128
		transport.MaxIdleConnsPerHost = 32
		defer transport.CloseIdleConnections()
		rt := &executor.Runtime{Root: root, Budget: executor.NewBudget(*cpu, *memory, *ioWidth, model.Seconds(*aging)), HTTP: &http.Client{Transport: transport, Timeout: 15 * time.Second, CheckRedirect: noRedirect}, Requests: semaphore.NewWeighted(int64(*ocr)), EmbedRequests: semaphore.NewWeighted(int64(*embed)), OCRLimit: *ocr, PDFLibrary: *pdf, Operators: executor.Builtins()}
		w := &worker.Worker{Registration: model.Registration{Session: model.ID(), Name: host, CPU: *cpu, Memory: *memory, Slots: n, Pool: *pool, Version: *version}, Client: client.Client{URL: *address, HTTP: &http.Client{Timeout: 2 * time.Second, CheckRedirect: noRedirect}}, Runtime: rt, Interval: model.Seconds(*interval), Grace: model.Seconds(*grace), Fatal: func(err error) { slog.Error("worker forced shutdown", "error", err); os.Exit(70) }}
		if *health != "" {
			handler := http.NewServeMux()
			handler.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
			handler.HandleFunc("GET /readyz", func(res http.ResponseWriter, _ *http.Request) {
				if w.Ready() {
					res.WriteHeader(200)
				} else {
					res.WriteHeader(503)
				}
			})
			go func() {
				if err := serve(ctx, *health, handler); err != nil {
					slog.Error("worker probe server", "error", err)
					os.Exit(1)
				}
			}()
		}
		return w.Run(ctx)
	case "doctor", "--version":
		return json.NewEncoder(os.Stdout).Encode(model.Object{"version": model.Version, "runtime": model.Object{"language": "go", "version": runtime.Version(), "execution_model": "goroutines"}})
	case "migrate":
		dsn := f.String("dsn", env("DATAFLOW_DATABASE_URL", "sqlite:///dataflow.db"), "metadata database")
		if err := f.Parse(args); err != nil {
			return err
		}
		startup, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		db, err := meta.Open(startup, *dsn, 30, 10000, 5*time.Second)
		if err != nil {
			return err
		}
		db.Close()
		return nil
	case "gc-failed-outputs":
		dsn := f.String("dsn", env("DATAFLOW_DATABASE_URL", "sqlite:///dataflow.db"), "metadata database")
		dir := f.String("data-root", env("DATAFLOW_DATA_ROOT", "."), "shared data root")
		days := f.Float64("days", 7, "retention in days")
		limit := f.Int("limit", 200, "maximum attempts to scan")
		apply := f.Bool("apply", false, "remove eligible failed attempt outputs")
		if err := f.Parse(args); err != nil {
			return err
		}
		root, err := control.Root(*dir)
		if err != nil {
			return err
		}
		db, err := meta.OpenMaintenance(ctx, *dsn)
		if err != nil {
			return err
		}
		defer db.Close()
		report, err := db.Clean(ctx, root, *days, *limit, *apply)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(report)
	case "probe":
		if len(args) != 1 {
			return model.Invalid("probe requires one HTTP URL")
		}
		response, err := (&http.Client{Timeout: 2 * time.Second, CheckRedirect: noRedirect}).Get(args[0])
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != 200 {
			return fmt.Errorf("probe returned %s", response.Status)
		}
		return nil
	case "submit", "get", "list", "wait", "cancel", "retry", "events", "workers", "drain":
		return commandAPI(ctx, f, command, args)
	default:
		return model.Invalid("unknown command " + command)
	}
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func serve(ctx context.Context, address string, handler http.Handler) error {
	srv := &http.Server{Addr: address, Handler: handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 32 << 10, BaseContext: func(net.Listener) context.Context { return ctx }}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		deadline, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if srv.Shutdown(deadline) != nil {
			srv.Close()
		}
	}()
	err := srv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		<-stopped
		return nil
	}
	return err
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
func envInt(name string, fallback int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return fallback
}

func commandAPI(ctx context.Context, f *flag.FlagSet, command string, args []string) error {
	address := f.String("url", env("DATAFLOW_URL", "http://127.0.0.1:8080"), "controller URL")
	key := f.String("key", "", "request idempotency key")
	timeout := f.Float64("timeout", 3600, "wait timeout in seconds")
	state := f.String("state", "", "task state filter")
	pool := f.String("pool", "", "task pool filter")
	limit := f.Int("limit", 100, "page size")
	cursor := f.String("cursor", "", "pagination cursor")
	var flags, positional []string
	for i := 0; i < len(args); i++ {
		v := args[i]
		if v == "--" {
			positional = append(positional, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(v, "-") {
			positional = append(positional, v)
			continue
		}
		flags = append(flags, v)
		if !strings.Contains(v, "=") && v != "-h" && v != "--help" && i+1 < len(args) {
			i++
			flags = append(flags, args[i])
		}
	}
	if err := f.Parse(append(flags, positional...)); err != nil {
		return err
	}
	c := client.Client{URL: *address, HTTP: &http.Client{Timeout: 90 * time.Second, CheckRedirect: noRedirect}}
	end := f.Arg(0)
	if command != "list" && command != "workers" && (end == "" || f.NArg() != 1) {
		return model.Invalid(command + " requires one argument")
	}
	task := "/v1/tasks/" + url.PathEscape(end)
	method, path := http.MethodGet, task
	var input any
	switch command {
	case "submit":
		data, err := os.ReadFile(end)
		if err != nil {
			return err
		}
		method, path, input = http.MethodPost, "/v1/tasks", json.RawMessage(data)
	case "list":
		query := url.Values{"limit": {strconv.Itoa(*limit)}, "state": {*state}, "pool": {*pool}, "cursor": {*cursor}}
		path = "/v1/tasks?" + query.Encode()
	case "workers":
		path = "/v1/workers"
	case "events":
		path += "/events"
	case "retry", "cancel":
		method = http.MethodPost
		path += "/" + command
	case "drain":
		method = http.MethodPost
		path = "/v1/workers/" + url.PathEscape(end) + "/drain"
	case "wait":
		if *timeout <= 0 {
			return model.Invalid("wait timeout must be positive")
		}
		wait, cancel := context.WithTimeout(ctx, model.Seconds(*timeout))
		defer cancel()
		timer := time.NewTicker(500 * time.Millisecond)
		defer timer.Stop()
		for {
			var task model.Object
			err := c.Request(wait, method, path, "", nil, &task)
			if err != nil && model.Status(err) < 500 {
				return err
			}
			if task["state"] == "SUCCEEDED" || task["state"] == "FAILED" || task["state"] == "CANCELLED" {
				if err = json.NewEncoder(os.Stdout).Encode(task); err != nil {
					return err
				}
				if task["state"] != "SUCCEEDED" {
					return fmt.Errorf("task %s", task["state"])
				}
				return nil
			}
			select {
			case <-wait.Done():
				return wait.Err()
			case <-timer.C:
			}
		}
	}
	if *key == "" && (command == "submit" || command == "retry") {
		*key = model.ID()
	}
	var value json.RawMessage
	if err := c.Request(ctx, method, path, *key, input, &value); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(value)
}
