// Command streambench compares file-ingestion runtimes using the same PDF and HTTP fixtures.
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Tan90degrees/DataFlowCore/internal/client"
	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

type runtimeSpec struct {
	name, executable string
	python           bool
}

type settings struct {
	slots, cpu, memory, dpi, large, small, largePages, smallPages, repetitions int
	idle                                                                       time.Duration
	fixture, library, temp, compression                                        string
}

type measurement struct {
	Compression   string             `json:"candidate_png_compression,omitempty"`
	StageSeconds  map[string]float64 `json:"stage_seconds_total,omitempty"`
	Run           string             `json:"runtime"`
	Scenario      string             `json:"scenario"`
	Repeat        int                `json:"repeat"`
	Pages         int                `json:"pages"`
	Elapsed       float64            `json:"elapsed_seconds"`
	Throughput    float64            `json:"pages_per_second"`
	IdlePSS       float64            `json:"idle_pss_mib"`
	IdleCPU       float64            `json:"idle_cpu_percent_one_core"`
	PeakPSS       float64            `json:"peak_pss_mib"`
	CPUSeconds    float64            `json:"workload_cpu_seconds"`
	ShortP95      float64            `json:"short_p95_seconds"`
	LargeP95      float64            `json:"large_p95_seconds"`
	FirstP95      float64            `json:"first_commit_p95_seconds"`
	PeakPages     int                `json:"peak_inflight_pages_per_file"`
	PeakReserve   float64            `json:"peak_page_reservation_mib_per_file"`
	OCRMiB        float64            `json:"ocr_payload_mib"`
	OCRRequests   int64              `json:"ocr_requests"`
	EmbedRequests int64              `json:"embedding_requests"`
}

func main() {
	var s settings
	goPath := flag.String("go-bin", "", "candidate dataflow Go binary")
	goBaseline := flag.String("baseline-go-bin", "", "baseline dataflow Go binary")
	python := flag.String("python-bin", "", "Python interpreter with the previous dataflowcore[pdf] installed")
	flag.StringVar(&s.library, "pdfium", os.Getenv("DATAFLOW_PDFIUM_LIBRARY"), "shared PDFium library for Go workers")
	flag.StringVar(&s.temp, "work-root", "", "directory for per-trial fixtures and logs (default temporary)")
	flag.StringVar(&s.compression, "candidate-png-compression", "", "candidate PNG compression override (fast or standard)")
	flag.StringVar(&s.fixture, "scenario", "both", "normal, slow or both")
	flag.IntVar(&s.slots, "slots", 4, "files per worker")
	flag.IntVar(&s.cpu, "cpu", 4, "CPU admission budget")
	flag.IntVar(&s.memory, "memory-mb", 1536, "memory admission budget")
	flag.IntVar(&s.dpi, "dpi", 144, "PDF resolution")
	flag.IntVar(&s.large, "large-files", 3, "number of larger documents")
	flag.IntVar(&s.small, "short-files", 12, "number of shorter documents")
	flag.IntVar(&s.largePages, "large-pages", 36, "pages per larger document")
	flag.IntVar(&s.smallPages, "short-pages", 5, "pages per shorter document")
	flag.IntVar(&s.repetitions, "repetitions", 3, "repetitions per runtime and scenario")
	flag.DurationVar(&s.idle, "idle", 2*time.Second, "idle sample interval")
	flag.Parse()
	trial := []runtimeSpec{}
	if *python != "" {
		trial = append(trial, runtimeSpec{"python", *python, true})
	}
	if *goBaseline != "" {
		trial = append(trial, runtimeSpec{"go-baseline", *goBaseline, false})
	}
	if *goPath != "" {
		trial = append(trial, runtimeSpec{"go", *goPath, false})
	}
	if len(trial) == 0 || s.slots < 1 || s.slots > 64 || s.cpu < 1 || s.memory < 256 || s.dpi < 36 || s.dpi > 200 || s.large < 1 || s.small < 1 || s.small+s.large > 100 || s.largePages < 1 || s.smallPages < 1 || s.repetitions < 1 || s.idle < time.Second || (s.compression != "" && s.compression != "fast" && s.compression != "standard") || (s.fixture != "normal" && s.fixture != "slow" && s.fixture != "both") {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(s, trial); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(s settings, runtimes []runtimeSpec) error {
	command := exec.Command("getconf", "CLK_TCK")
	hzRaw, err := command.Output()
	if err != nil {
		return err
	}
	hz, err := strconv.ParseFloat(strings.TrimSpace(string(hzRaw)), 64)
	if err != nil || hz <= 0 {
		return fmt.Errorf("invalid CLK_TCK")
	}
	output := json.NewEncoder(os.Stdout)
	for repeat := 0; repeat < s.repetitions; repeat++ {
		order := slices.Clone(runtimes)
		// Rotate order to distribute host and cache effects over the repetitions.
		order = append(order[repeat%len(order):], order[:repeat%len(order)]...)
		for _, name := range []string{"normal", "slow"} {
			if s.fixture != "both" && s.fixture != name {
				continue
			}
			for _, rt := range order {
				stats, err := benchmark(s, rt, name, repeat+1, hz)
				if err != nil {
					return fmt.Errorf("%s/%s/%d: %w", rt.name, name, repeat+1, err)
				}
				if err = output.Encode(stats); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func benchmark(s settings, rt runtimeSpec, scenario string, repeat int, hz float64) (measurement, error) {
	stats := measurement{Run: rt.name, Scenario: scenario, Repeat: repeat, Pages: s.large*s.largePages + s.small*s.smallPages}
	parent := s.temp
	if parent != "" {
		var err error
		parent, err = filepath.Abs(parent)
		if err != nil {
			return stats, err
		}
	}
	root, err := os.MkdirTemp(parent, "dataflow-streambench-")
	if err != nil {
		return stats, err
	}
	if s.temp == "" {
		defer os.RemoveAll(root)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	// Benchmark the steady state path on an empty index. Legacy binaries
	// can race while concurrently creating the same output parent or index.
	if err = os.Mkdir(filepath.Join(root, "outputs"), 0750); err != nil {
		return stats, err
	}
	if err = os.WriteFile(filepath.Join(root, "page-index.sqlite"), nil, 0640); err != nil {
		return stats, err
	}
	paths := make([]string, 0, s.large+s.small)
	for i := 0; i < s.large+s.small; i++ {
		width, height, pages := 420, 595, s.smallPages
		if i < s.large {
			width, height, pages = 612, 792, s.largePages
		}
		path := filepath.Join(root, fmt.Sprintf("document-%02d.pdf", i))
		if err = writePDF(path, width, height, pages); err != nil {
			return stats, err
		}
		paths = append(paths, path)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return stats, err
	}
	port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	listener.Close()
	base := "http://127.0.0.1:" + port
	api := client.Client{URL: base, HTTP: &http.Client{Timeout: 3 * time.Second}}
	modelServer := &fixture{slow: scenario == "slow"}
	server := httptest.NewServer(modelServer)
	defer server.Close()
	ctrl, err := start(root, rt, "control", "--port", port, "--lease", "6", "--data-root", root, "--dsn", "sqlite:///"+filepath.Join(root, "metadata.sqlite"))
	if err != nil {
		return stats, err
	}
	defer ctrl.stop()
	if err = wait(ctx, time.Second*10, func() bool { return api.Request(ctx, "GET", "/readyz", "", nil, nil) == nil }); err != nil {
		return stats, ctrl.failure(err)
	}
	args := []string{"worker", "--url", base, "--data-root", root, "--slots", strconv.Itoa(s.slots), "--cpu", strconv.Itoa(s.cpu), "--memory-mb", strconv.Itoa(s.memory), "--interval", "0.1"}
	pdfOperator, receiptOperator := "document:stream_pdf", "document:receipt"
	if rt.python {
		pdfOperator, receiptOperator = "dataflowcore.examples.pdf_ingestion:index_pdf", "dataflowcore.examples.ingestion:receipt"
		args = append(args, "--work-root", filepath.Join(root, "worker"), "--runner-io-map-workers", "5", "--runner-max-tasks", "0")
	} else {
		args = append(args, "--ocr-concurrency", strconv.Itoa(s.slots*4), "--embedding-concurrency", strconv.Itoa(s.slots))
		if s.library != "" {
			args = append(args, "--pdfium-library", s.library)
		}
	}
	worker, err := start(root, rt, args...)
	if err != nil {
		return stats, err
	}
	defer worker.stop()
	if err = wait(ctx, 15*time.Second, func() bool {
		var reply struct {
			Workers []struct {
				Online  bool
				Runtime struct {
					RunnerProcesses *int `json:"runner_processes"`
				}
			}
		}
		e := api.Request(ctx, "GET", "/v1/workers", "", nil, &reply)
		if e != nil || len(reply.Workers) == 0 || !reply.Workers[0].Online {
			return false
		}
		count := reply.Workers[0].Runtime.RunnerProcesses
		return !rt.python || (count != nil && *count == s.slots)
	}); err != nil {
		return stats, worker.failure(err)
	}
	pids := []int{ctrl.cmd.Process.Pid, worker.cmd.Process.Pid}
	initial, err := sample(pids)
	if err != nil {
		return stats, err
	}
	if rt.python && initial.processes < s.slots+2 {
		return stats, fmt.Errorf("sampled %d Python processes, expected the controller, worker and %d runners", initial.processes, s.slots)
	}
	idleStart := time.Now()
	idlePeak := initial.pss
	for time.Since(idleStart) < s.idle {
		time.Sleep(50 * time.Millisecond)
		current, err := sample(pids)
		if err != nil {
			return stats, err
		}
		idlePeak = max(idlePeak, current.pss)
	}
	before, err := sample(pids)
	if err != nil {
		return stats, err
	}
	stats.IdleCPU = float64(before.ticks-initial.ticks) / hz / time.Since(idleStart).Seconds() * 100
	stats.IdlePSS = float64(idlePeak) / 1024
	startAt := time.Now()
	ids := []string{}
	for i, path := range paths {
		data := model.Object{"input_path": path, "retry_delay": 0, "max_attempts": 1, "timeout": 90,
			"steps": []model.Object{
				{"id": "index", "callable": pdfOperator, "workload": "cpu", "resources": model.Resources{CPU: 1, Memory: 256}},
				{"id": "receipt", "callable": receiptOperator, "depends_on": []string{"index"}, "workload": "io", "resources": model.Resources{CPU: 0.1, Memory: 32}},
			},
			"parameters": model.Object{"ocr_url": server.URL + "/ocr", "ocr_profile": "mock-v1", "embedding_url": server.URL + "/embedding", "embedding_model": "mock", "pdf_dpi": s.dpi,
				"page_buffer_mb": 128, "inflight_pages": 6, "ocr_workers": 4, "chunk_size": 128, "overlap": 16, "batch_items": 16, "batch_wait_ms": 25},
		}
		if rt.name == "go" && s.compression != "" {
			data["parameters"].(model.Object)["png_compression"] = s.compression
			stats.Compression = s.compression
		}
		var reply struct{ ID string }
		if err = api.Request(ctx, "POST", "/v1/tasks", fmt.Sprint(i), data, &reply); err != nil {
			return stats, ctrl.failure(err)
		}
		if reply.ID == "" {
			return stats, fmt.Errorf("empty submitted task ID")
		}
		ids = append(ids, reply.ID)
	}
	peakPSS := before.pss
	for {
		current, err := sample(pids)
		if err != nil {
			return stats, worker.failure(err)
		}
		peakPSS = max(peakPSS, current.pss)
		var response struct {
			Tasks []struct {
				ID, State string
				Error     *string
			}
		}
		if err = api.Request(ctx, "POST", "/v1/tasks/status", "", model.Object{"task_ids": ids}, &response); err != nil {
			return stats, ctrl.failure(err)
		}
		done := 0
		for _, task := range response.Tasks {
			switch task.State {
			case "SUCCEEDED":
				done++
			case "FAILED", "CANCELLED":
				reason := task.State
				if task.Error != nil {
					reason = *task.Error
				}
				return stats, worker.failure(fmt.Errorf("task %s: %s", task.ID, reason))
			}
		}
		if done == len(ids) {
			stats.Elapsed = time.Since(startAt).Seconds()
			stats.CPUSeconds = float64(current.ticks-before.ticks) / hz
			break
		}
		select {
		case <-ctx.Done():
			return stats, worker.failure(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	stats.PeakPSS = float64(peakPSS) / 1024
	stats.Throughput = float64(stats.Pages) / stats.Elapsed
	short, large, first := []float64{}, []float64{}, []float64{}
	actualPages := 0
	for i, id := range ids {
		var task struct {
			Created float64 `json:"created_at"`
			Updated float64 `json:"updated_at"`
			Result  struct {
				Steps map[string]struct {
					Pages  int
					Stream struct {
						First *float64           `json:"first_commit_seconds"`
						Pages int                `json:"peak_inflight_pages"`
						Bytes int64              `json:"peak_reserved_page_bytes"`
						Stage map[string]float64 `json:"stage_seconds"`
					}
				}
			}
		}
		if err = api.Request(ctx, "GET", "/v1/tasks/"+id, "", nil, &task); err != nil {
			return stats, err
		}
		value := task.Result.Steps["index"]
		actualPages += value.Pages
		if len(value.Stream.Stage) > 0 && stats.StageSeconds == nil {
			stats.StageSeconds = map[string]float64{}
		}
		for name, total := range value.Stream.Stage {
			stats.StageSeconds[name] += total
		}
		stats.PeakPages = max(stats.PeakPages, value.Stream.Pages)
		stats.PeakReserve = max(stats.PeakReserve, float64(value.Stream.Bytes)/(1024*1024))
		if value.Stream.First == nil {
			return stats, fmt.Errorf("missing first-commit timing for %s", id)
		}
		first = append(first, *value.Stream.First)
		if i < s.large {
			large = append(large, task.Updated-task.Created)
		} else {
			short = append(short, task.Updated-task.Created)
		}
	}
	if actualPages != stats.Pages || modelServer.ocrRequests.Load() != int64(stats.Pages) {
		return stats, fmt.Errorf("page count does not match: expected %d, result %d, OCR %d", stats.Pages, actualPages, modelServer.ocrRequests.Load())
	}
	stats.ShortP95, stats.LargeP95, stats.FirstP95 = p95(short), p95(large), p95(first)
	stats.OCRMiB = float64(modelServer.ocrBytes.Load()) / (1024 * 1024)
	stats.OCRRequests, stats.EmbedRequests = modelServer.ocrRequests.Load(), modelServer.embedRequests.Load()
	return stats, nil
}

func p95(v []float64) float64 { slices.Sort(v); return v[int(math.Ceil(0.95*float64(len(v))))-1] }

type fixture struct {
	slow                                 bool
	ocrRequests, ocrBytes, embedRequests atomic.Int64
}

func (f *fixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var out any
	delay := 3 * time.Millisecond
	switch r.URL.Path {
	case "/ocr":
		var header [24]byte
		n, err := io.ReadFull(r.Body, header[:])
		if err != nil || string(header[1:4]) != "PNG" {
			http.Error(w, "expected PNG", 400)
			return
		}
		size, err := io.Copy(io.Discard, r.Body)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		f.ocrBytes.Add(int64(n) + size)
		f.ocrRequests.Add(1)
		width := binary.BigEndian.Uint32(header[16:20])
		if f.slow && width > 900 {
			delay = 16 * time.Millisecond
		}
		out = model.Object{"text": strings.Repeat("DataFlow 文档入库基准。OCR page with figures, tables and text. ", 9)}
	case "/embedding":
		var req struct{ Input []string }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Input) == 0 {
			http.Error(w, "invalid batch", 400)
			return
		}
		f.embedRequests.Add(1)
		if f.slow {
			delay = 85 * time.Millisecond
		}
		rows := make([]model.Object, len(req.Input))
		for i, item := range req.Input {
			rows[i] = model.Object{"index": i, "embedding": []float64{float64(len(item)), 0.25, 0.125, 0.0625}}
		}
		out = model.Object{"data": rows}
	default:
		http.NotFound(w, r)
		return
	}
	select {
	case <-r.Context().Done():
		return
	case <-time.After(delay):
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}

type process struct {
	cmd    *exec.Cmd
	log    string
	exited chan error
}

func start(root string, rt runtimeSpec, args ...string) (process, error) {
	p := process{log: filepath.Join(root, args[0]+".log"), exited: make(chan error, 1)}
	if rt.python {
		args = append([]string{"-m", "dataflowcore.cli"}, args...)
	}
	p.cmd = exec.Command(rt.executable, args...)
	p.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	log, err := os.Create(p.log)
	if err != nil {
		return p, err
	}
	p.cmd.Stdout, p.cmd.Stderr = log, log
	if err = p.cmd.Start(); err != nil {
		log.Close()
		return p, err
	}
	log.Close()
	go func() { p.exited <- p.cmd.Wait() }()
	return p, nil
}
func (p process) stop() {
	syscall.Kill(-p.cmd.Process.Pid, syscall.SIGTERM)
	select {
	case <-p.exited:
	case <-time.After(4 * time.Second):
		syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
		<-p.exited
	}
}
func (p process) failure(err error) error {
	data, _ := os.ReadFile(p.log)
	if len(data) > 4096 {
		data = data[len(data)-4096:]
	}
	return fmt.Errorf("%w (log %s)\n%s", err, p.log, data)
}

func wait(ctx context.Context, max time.Duration, check func() bool) error {
	until := time.Now().Add(max)
	for time.Now().Before(until) {
		if check() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
	return errors.New("service did not become ready")
}
