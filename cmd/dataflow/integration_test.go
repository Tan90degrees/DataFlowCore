package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"image"
	_ "image/png"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tan90degrees/DataFlowCore/internal/client"
	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

func TestProcess(t *testing.T) {
	if os.Getenv("DATAFLOW_TEST_PROCESS") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			mainArgs := os.Args[i+1:]
			os.Args = append([]string{"dataflow"}, mainArgs...)
			main()
			return
		}
	}
	t.Fatal("missing subprocess args")
}

type cluster struct {
	t               *testing.T
	root, dsn, port string
	client          client.Client
}

func newCluster(t *testing.T, postgres bool) *cluster {
	t.Helper()
	root := t.TempDir()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	listener.Close()
	dsn := "sqlite:///" + filepath.Join(root, "state.sqlite")
	if postgres {
		base := os.Getenv("DATAFLOW_GO_TEST_POSTGRES")
		if base == "" {
			t.Skip("DATAFLOW_GO_TEST_POSTGRES is unset")
		}
		parsed, err := url.Parse(base)
		if err != nil {
			t.Fatal(err)
		}
		sqlDB, err := sql.Open("pgx", base)
		if err != nil {
			t.Fatal(err)
		}
		schema := "test_" + strings.ReplaceAll(model.ID(), "-", "")
		if _, err = sqlDB.Exec("CREATE SCHEMA " + schema); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { sqlDB.Exec("DROP SCHEMA " + schema + " CASCADE"); sqlDB.Close() })
		query := parsed.Query()
		query.Set("search_path", schema)
		parsed.RawQuery = query.Encode()
		dsn = parsed.String()
	}
	return &cluster{t, root, dsn, port, client.Client{URL: "http://127.0.0.1:" + port, HTTP: &http.Client{Timeout: 3 * time.Second}}}
}

func (c *cluster) start(args ...string) *exec.Cmd {
	c.t.Helper()
	argv := append([]string{"-test.run=^TestProcess$", "--"}, args...)
	cmd := exec.Command(os.Args[0], argv...)
	cmd.Env = append(os.Environ(), "DATAFLOW_TEST_PROCESS=1")
	log, err := os.CreateTemp(c.root, "process-*.log")
	if err != nil {
		c.t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = log, log
	if err = cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() {
		cmd.Process.Kill()
		if cmd.ProcessState == nil {
			cmd.Wait()
		}
		log.Close()
		if c.t.Failed() {
			data, _ := os.ReadFile(log.Name())
			c.t.Logf("%v:\n%s", args, data)
		}
	})
	return cmd
}

func (c *cluster) controller() *exec.Cmd {
	p := c.start("control", "--port", c.port, "--data-root", c.root, "--dsn", c.dsn, "--lease", "2", "--upload-min-free-bytes", "0")
	eventually(c.t, func() bool { return c.client.Request(context.Background(), "GET", "/readyz", "", nil, nil) == nil })
	return p
}
func (c *cluster) worker(args ...string) *exec.Cmd {
	return c.start(append([]string{"worker", "--url", c.client.URL, "--data-root", c.root, "--slots", "2", "--interval", "0.08"}, args...)...)
}
func (c *cluster) call(method, path, key string, value any) model.Object {
	c.t.Helper()
	var out model.Object
	if err := c.client.Request(context.Background(), method, path, key, value, &out); err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	return out
}
func (c *cluster) state(id, state string) model.Object {
	c.t.Helper()
	var out model.Object
	eventually(c.t, func() bool {
		out = c.call("GET", "/v1/tasks/"+id, "", nil)
		if state != "FAILED" && out["state"] == "FAILED" {
			c.t.Fatalf("task failed: %v", out["error"])
		}
		return out["state"] == state
	})
	return out
}
func eventually(t *testing.T, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition did not become true")
}
func kill(t *testing.T, p *exec.Cmd) {
	t.Helper()
	if err := p.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	p.Wait()
}

func delaySpec(path string, seconds float64) model.Object {
	return model.Object{"input_path": path, "retry_delay": 0, "timeout": 15, "steps": []model.Object{
		{"id": "preview", "callable": "builtin:delay", "parameters": model.Object{"seconds": seconds}},
		{"id": "count", "callable": "builtin:read_text", "workload": "io"},
		{"id": "write", "callable": "builtin:write_json", "depends_on": []string{"preview", "count"}, "workload": "io"},
	}}
}

func TestControllerRestartAndWorkerLoss(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			c := newCluster(t, backend == "postgres")
			control := c.controller()
			worker := c.worker()
			path := filepath.Join(c.root, "input.txt")
			if err := os.WriteFile(path, []byte("go dag"), 0640); err != nil {
				t.Fatal(err)
			}
			spec := delaySpec(path, 0.8)
			task := c.call("POST", "/v1/tasks", "stable-key", spec)
			id := task["id"].(string)
			c.state(id, "RUNNING")
			kill(t, control)
			c.controller()
			duplicate := c.call("POST", "/v1/tasks", "stable-key", spec)
			if duplicate["id"] != id {
				t.Fatal("submission replay returned a different task")
			}
			done := c.state(id, "SUCCEEDED")
			if done["attempt_count"] != float64(1) {
				t.Fatalf("control restart changed the attempt: %v", done["attempt_count"])
			}
			result := done["result"].(map[string]any)
			if len(result["files"].([]any)) != 1 {
				t.Fatalf("missing output manifest: %v", result)
			}
			task = c.call("POST", "/v1/tasks", "worker-failure", delaySpec(path, 1))
			id = task["id"].(string)
			c.state(id, "RUNNING")
			kill(t, worker)
			c.worker()
			done = c.state(id, "SUCCEEDED")
			attempts := done["attempts"].([]any)
			if len(attempts) != 2 || attempts[0].(map[string]any)["state"] != "LOST" {
				t.Fatalf("missing lease recovery: %v", attempts)
			}
			task = c.call("POST", "/v1/tasks", "stop", delaySpec(path, 15))
			id = task["id"].(string)
			c.state(id, "RUNNING")
			c.call("POST", "/v1/tasks/"+id+"/cancel", "", nil)
			c.state(id, "CANCELLED")
		})
	}
}

func makePDF(path string, widths ...int) error {
	var data bytes.Buffer
	data.WriteString("%PDF-1.4\n")
	offsets := []int{0}
	object := func(id int, body string) {
		offsets = append(offsets, data.Len())
		fmt.Fprintf(&data, "%d 0 obj\n%s\nendobj\n", id, body)
	}
	object(1, "<< /Type /Catalog /Pages 2 0 R >>")
	var kids bytes.Buffer
	for i := range widths {
		fmt.Fprintf(&kids, "%d 0 R ", i+3)
	}
	object(2, fmt.Sprintf("<< /Type /Pages /Count %d /Kids [%s] >>", len(widths), kids.String()))
	for i, width := range widths {
		object(i+3, fmt.Sprintf("<< /Type /Page /Parent 2 0 R /MediaBox [0 0 %d 100] /Resources << >> >>", width))
	}
	xref := data.Len()
	fmt.Fprintf(&data, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for _, offset := range offsets[1:] {
		fmt.Fprintf(&data, "%010d 00000 n \n", offset)
	}
	fmt.Fprintf(&data, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), xref)
	return os.WriteFile(path, data.Bytes(), 0640)
}

func TestPDFStreamsAndReusesCommittedVectors(t *testing.T) {
	library := os.Getenv("DATAFLOW_PDFIUM_LIBRARY")
	if library == "" {
		t.Skip("DATAFLOW_PDFIUM_LIBRARY is unset")
	}
	c := newCluster(t, false)
	c.controller()
	worker := c.worker("--pdfium-library", library)
	releaseFirst := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(releaseFirst) })
	embeds := make(chan []string, 10)
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/ocr":
			img, _, err := image.DecodeConfig(r.Body)
			if err != nil {
				http.Error(w, "invalid PNG", 400)
				return
			}
			text := "later page"
			if img.Width == 100 {
				select {
				case <-releaseFirst:
				case <-r.Context().Done():
					return
				}
				text = "first page"
			}
			json.NewEncoder(w).Encode(model.Object{"text": text})
		case "/embed":
			var request struct{ Input []string }
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			embeds <- request.Input
			data := []model.Object{}
			for i, item := range request.Input {
				data = append(data, model.Object{"index": i, "embedding": []int{len(item)}})
			}
			json.NewEncoder(w).Encode(model.Object{"data": data})
		default:
			http.NotFound(w, r)
		}
	}))
	defer func() { once.Do(func() { close(releaseFirst) }); service.Close() }()
	path := filepath.Join(c.root, "input.pdf")
	if err := makePDF(path, 100, 200); err != nil {
		t.Fatal(err)
	}
	spec := model.Object{"input_path": path, "retry_delay": 0, "timeout": 20, "steps": []model.Object{
		{"id": "index", "callable": "document:stream_pdf"}, {"id": "receipt", "callable": "document:receipt", "depends_on": []string{"index"}, "workload": "io"},
	}, "parameters": model.Object{"ocr_url": service.URL + "/ocr", "ocr_profile": "test", "embedding_url": service.URL + "/embed", "embedding_model": "test", "pdf_dpi": 72, "inflight_pages": 2, "page_buffer_mb": 16}}
	task := c.call("POST", "/v1/tasks", "pdf", spec)
	id := task["id"].(string)
	database := filepath.Join(c.root, "page-index.sqlite")
	eventually(t, func() bool {
		stat, err := os.Stat(database)
		if err != nil || stat.Size() == 0 {
			return false
		}
		conn, err := sql.Open("sqlite3", database)
		if err != nil {
			return false
		}
		defer conn.Close()
		var page int
		return conn.QueryRow("SELECT page FROM page_vectors").Scan(&page) == nil && page == 1
	})
	c.state(id, "RUNNING")
	kill(t, worker)
	c.worker("--pdfium-library", library)
	once.Do(func() { close(releaseFirst) })
	done := c.state(id, "SUCCEEDED")
	stream := done["result"].(map[string]any)["steps"].(map[string]any)["index"].(map[string]any)["stream"].(map[string]any)
	if stream["chunks_committed"] != float64(2) || stream["chunks_inserted"] != float64(1) {
		t.Fatalf("idempotency or pipeline failure: %v", stream)
	}
	if stream["peak_inflight_pages"].(float64) > 2 || stream["peak_reserved_page_bytes"].(float64) > 16<<20 {
		t.Fatalf("budget exceeded: %v", stream)
	}
	if len(embeds) != 2 {
		t.Fatalf("unexpected embedding calls: %d", len(embeds))
	}
	if got := <-embeds; len(got) != 1 || got[0] != "later page" {
		t.Fatalf("unexpected first embedding: %v", got)
	}
}

func TestUploadFlow(t *testing.T) {
	c := newCluster(t, false)
	c.controller()
	send := func(text string) *http.Response {
		req, err := http.NewRequest("POST", c.client.URL+"/v1/files?filename=doc.txt", bytes.NewBufferString(text))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("Idempotency-Key", "upload-key")
		res, err := c.client.HTTP.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	for _, test := range []struct {
		text string
		code int
	}{{"hello", 201}, {"hello", 200}, {"world", 409}} {
		res := send(test.text)
		io.Copy(io.Discard, res.Body)
		res.Body.Close()
		if res.StatusCode != test.code {
			t.Fatalf("upload %q returned %s", test.text, res.Status)
		}
	}
	uploaded := c.call("GET", "/v1/files", "upload-key", nil)
	if uploaded["input_sha256"] != model.Digest([]byte("hello")) {
		t.Fatalf("invalid checksum: %v", uploaded)
	}
}

func TestPDFBackpressureWithSlowEmbedding(t *testing.T) {
	library := os.Getenv("DATAFLOW_PDFIUM_LIBRARY")
	if library == "" {
		t.Skip("DATAFLOW_PDFIUM_LIBRARY is unset")
	}
	c := newCluster(t, false)
	c.controller()
	c.worker("--pdfium-library", library)
	release := make(chan struct{})
	var once sync.Once
	var ocr, embedding atomic.Int64
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ocr":
			io.Copy(io.Discard, r.Body)
			ocr.Add(1)
			json.NewEncoder(w).Encode(model.Object{"text": "one page"})
		case "/embed":
			io.Copy(io.Discard, r.Body)
			embedding.Add(1)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			json.NewEncoder(w).Encode(model.Object{"data": []model.Object{{"index": 0, "embedding": []int{1}}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer func() { once.Do(func() { close(release) }); service.Close() }()
	pages := make([]int, 12)
	for i := range pages {
		pages[i] = 200
	}
	path := filepath.Join(c.root, "pages.pdf")
	if err := makePDF(path, pages...); err != nil {
		t.Fatal(err)
	}
	spec := model.Object{"input_path": path, "retry_delay": 0, "timeout": 20, "steps": []model.Object{
		{"id": "index", "callable": "document:stream_pdf"},
	}, "parameters": model.Object{"ocr_url": service.URL + "/ocr", "ocr_profile": "test", "embedding_url": service.URL + "/embed", "embedding_model": "test", "pdf_dpi": 72, "inflight_pages": 2, "page_buffer_mb": 16, "batch_items": 1}}
	task := c.call("POST", "/v1/tasks", "pdf-backpressure", spec)
	eventually(t, func() bool { return embedding.Load() == 1 && ocr.Load() >= 2 })
	time.Sleep(150 * time.Millisecond)
	if ocr.Load() > 3 || embedding.Load() != 1 {
		t.Fatalf("slow sink accumulated work: ocr=%d embedding=%d", ocr.Load(), embedding.Load())
	}
	once.Do(func() { close(release) })
	done := c.state(task["id"].(string), "SUCCEEDED")
	stream := done["result"].(map[string]any)["steps"].(map[string]any)["index"].(map[string]any)["stream"].(map[string]any)
	if stream["chunks_committed"] != float64(12) || stream["peak_inflight_pages"].(float64) > 2 {
		t.Fatalf("invalid pipeline result: %v", stream)
	}
}
