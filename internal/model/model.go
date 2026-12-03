package model

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const Version = "1.0.0"
const RuntimeVersion = "go-v1"

type Object = map[string]any

type Fault struct {
	Status  int
	Message string
}

func (e *Fault) Error() string      { return e.Message }
func Invalid(message string) error  { return &Fault{400, message} }
func Conflict(message string) error { return &Fault{409, message} }
func Missing(message string) error  { return &Fault{404, message} }
func Status(err error) int {
	var fault *Fault
	if errors.As(err, &fault) {
		return fault.Status
	}
	return 503
}

func ID() string {
	var data [16]byte
	rand.Read(data[:])
	data[6] = data[6]&0x0f | 0x40
	data[8] = data[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", data[:4], data[4:6], data[6:8], data[8:10], data[10:])
}
func Digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
func Fingerprint(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return Digest(data), nil
}
func Seconds(value float64) time.Duration { return time.Duration(value * float64(time.Second)) }

type Resources struct {
	CPU    float64 `json:"cpu"`
	Memory int     `json:"memory_mb"`
}

type Step struct {
	ID        string     `json:"id"`
	Callable  string     `json:"callable"`
	Depends   []string   `json:"depends_on,omitempty"`
	Params    Object     `json:"parameters,omitempty"`
	Workload  string     `json:"workload,omitempty"`
	Resources *Resources `json:"resources,omitempty"`
}

type Spec struct {
	Name       string  `json:"name"`
	Input      string  `json:"input_path"`
	SHA        string  `json:"input_sha256,omitempty"`
	Pool       string  `json:"pool"`
	Version    string  `json:"runtime_version"`
	Attempts   int     `json:"max_attempts"`
	Retry      float64 `json:"retry_delay"`
	Timeout    float64 `json:"timeout"`
	Params     Object  `json:"parameters"`
	Steps      []Step  `json:"steps"`
	Scheduling string  `json:"scheduling,omitempty"`
	CPU        float64 `json:"cpu,omitempty"`
	Memory     int     `json:"memory_mb,omitempty"`
	DAGWorkers int     `json:"dag_workers,omitempty"`
	IOWorkers  int     `json:"io_workers,omitempty"`
}

var identifier = regexp.MustCompile(`^[A-Za-z0-9_-]{1,100}$`)
var callable = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.-]*:[A-Za-z_][A-Za-z0-9_.-]*$`)
var checksum = regexp.MustCompile(`^[a-f0-9]{64}$`)

func Decode(data []byte, dst any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		return Invalid(err.Error())
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return Invalid("expected one JSON value")
	}
	return nil
}

func Parse(data []byte, legacy bool) (Spec, error) {
	s := Spec{Name: "file-task", Pool: "default", Version: RuntimeVersion, Attempts: 3, Retry: 2, Timeout: 3600, Params: Object{}, CPU: 1, Memory: 256, DAGWorkers: 2, IOWorkers: 16, Scheduling: "operator"}
	if legacy {
		s.Scheduling = "task"
	}
	if err := Decode(data, &s); err != nil {
		return s, err
	}
	if s.Name == "" || s.Pool == "" || s.Version == "" || len(s.Name) > 4096 || len(s.Pool) > 4096 || len(s.Version) > 4096 || !filepath.IsAbs(s.Input) || len(s.Input) > 4096 {
		return s, Invalid("invalid name, pool, runtime_version or absolute input_path")
	}
	if (s.SHA != "" && !checksum.MatchString(s.SHA)) || s.Params == nil || s.Attempts < 1 || s.Attempts > 100 || s.Retry < 0 || s.Retry > 86400 || s.Timeout < 0.1 || s.Timeout > 604800 || s.DAGWorkers < 1 || s.DAGWorkers > 256 || s.IOWorkers < 1 || s.IOWorkers > 256 {
		return s, Invalid("invalid checksum, parameters or retry, timeout or worker settings")
	}
	if s.Scheduling != "task" && s.Scheduling != "operator" {
		return s, Invalid("invalid scheduling mode")
	}
	if !validResource(s.CPU, s.Memory) || (s.Scheduling == "task" && (math.Trunc(s.CPU) != s.CPU || s.CPU < 1)) {
		return s, Invalid("invalid task resource limits")
	}
	if len(s.Steps) == 0 || len(s.Steps) > 1000 {
		return s, Invalid("steps must contain 1..1000 operators")
	}
	cpu, memory := 0.0, 0
	for i := range s.Steps {
		node := &s.Steps[i]
		if !identifier.MatchString(node.ID) || !callable.MatchString(node.Callable) {
			return s, Invalid("invalid step id or callable")
		}
		if s.Scheduling == "task" {
			if node.Workload != "" || node.Resources != nil {
				return s, Invalid("step resources require operator scheduling")
			}
			continue
		}
		if node.Workload == "" {
			node.Workload = "cpu"
		}
		if node.Resources == nil {
			node.Resources = &Resources{s.CPU, s.Memory}
		}
		r := node.Resources
		if (node.Workload != "cpu" && node.Workload != "io") || !validResource(r.CPU, r.Memory) || (node.Workload == "cpu" && r.CPU < 0.001) {
			return s, Invalid("invalid operator workload or resource limits")
		}
		cpu = max(cpu, r.CPU)
		memory = max(memory, r.Memory)
	}
	if s.Scheduling == "operator" {
		s.CPU = cpu
		s.Memory = memory
	}
	if _, err := s.Layers(); err != nil {
		return s, err
	}
	return s, nil
}

func validResource(cpu float64, memory int) bool {
	return cpu >= 0 && cpu <= 1024 && math.Abs(cpu*1000-math.Round(cpu*1000)) < 1e-7 && memory >= 1 && memory <= 1048576
}

func (s Spec) Public() Spec {
	if s.Scheduling == "operator" {
		s.Scheduling = ""
		s.CPU = 0
		s.Memory = 0
		s.DAGWorkers = 0
		s.IOWorkers = 0
	}
	return s
}

func (s Spec) Layers() ([][]string, error) {
	pending := map[string]int{}
	downstream := map[string][]string{}
	ready := []string{}
	for _, node := range s.Steps {
		if _, ok := pending[node.ID]; ok {
			return nil, Invalid("duplicate step id")
		}
		pending[node.ID] = len(node.Depends)
		if len(node.Depends) == 0 {
			ready = append(ready, node.ID)
		}
	}
	for _, node := range s.Steps {
		seen := map[string]bool{}
		for _, id := range node.Depends {
			if _, ok := pending[id]; !ok || seen[id] || id == node.ID {
				return nil, Invalid("unknown, duplicate or self dependency")
			}
			seen[id] = true
			downstream[id] = append(downstream[id], node.ID)
		}
	}
	var layers [][]string
	count := 0
	for len(ready) > 0 {
		layers = append(layers, ready)
		count += len(ready)
		next := []string{}
		for _, id := range ready {
			for _, child := range downstream[id] {
				pending[child]--
				if pending[child] == 0 {
					next = append(next, child)
				}
			}
		}
		ready = next
	}
	if count != len(s.Steps) {
		return nil, Invalid("DAG has a cycle")
	}
	return layers, nil
}

// UnderRoot resolves symlinks in every existing ancestor, including for new files.
func UnderRoot(root, path string) (string, error) {
	return underRoot(root, path, filepath.EvalSymlinks)
}

func underRoot(root, path string, evaluate func(string) (string, error)) (string, error) {
	if !filepath.IsAbs(path) {
		path = filepath.Join(root, path)
	}
	current := filepath.Clean(path)
	suffix := []string{}
	for {
		resolved, err := evaluate(current)
		if errors.Is(err, os.ErrNotExist) {
			// An index or output directory can be published between the two
			// system calls. Resolve the newly visible path before walking upward.
			info, statErr := os.Lstat(current)
			if statErr == nil {
				resolved, err = evaluate(current)
				if errors.Is(err, os.ErrNotExist) && info.Mode()&os.ModeSymlink != 0 {
					return "", Invalid("dangling symlink in data path")
				}
			} else if !errors.Is(statErr, os.ErrNotExist) {
				return "", statErr
			}
		}
		if err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			rel, err := filepath.Rel(root, resolved)
			if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return "", Invalid("path is outside the configured data root")
			}
			return resolved, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", err
		}
		suffix = append(suffix, filepath.Base(current))
		current = parent
	}
}

type reader struct {
	ctx    context.Context
	source io.Reader
}

func (r reader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.source.Read(b)
}

func FileSHA(ctx context.Context, path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	st, err := file.Stat()
	if err != nil {
		return "", err
	}
	if !st.Mode().IsRegular() {
		return "", Invalid("input must be a regular file")
	}
	h := sha256.New()
	if _, err = io.Copy(h, reader{ctx, file}); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

type Identity struct {
	Task    string `json:"tid"`
	Attempt string `json:"aid"`
	Session string `json:"session_id"`
	Token   string `json:"token"`
}

type Assignment struct {
	Task    string  `json:"task_id"`
	Attempt string  `json:"attempt_id"`
	Token   string  `json:"token"`
	Number  int     `json:"number"`
	Spec    Spec    `json:"spec"`
	Lease   float64 `json:"lease_seconds"`
}

func (a Assignment) Identity(session string) Identity {
	return Identity{a.Task, a.Attempt, session, a.Token}
}

type Registration struct {
	Session string `json:"session_id"`
	Name    string `json:"name"`
	Pool    string `json:"pool"`
	Version string `json:"runtime_version"`
	Slots   int    `json:"slots"`
	CPU     int    `json:"cpu"`
	Memory  int    `json:"memory_mb"`
}

func (r Registration) Validate() error {
	for _, v := range []string{r.Session, r.Name, r.Pool, r.Version} {
		if v == "" || len(v) > 200 {
			return Invalid("invalid worker identity")
		}
	}
	if r.Slots < 1 || r.Slots > 256 || r.CPU < 1 || r.CPU > 1024 || r.Memory < 1 || r.Memory > 1048576 {
		return Invalid("invalid worker capacity")
	}
	return nil
}

type Renewal struct {
	Identity
	Progress json.RawMessage `json:"progress,omitempty"`
}

type Completion struct {
	Identity
	State     string          `json:"state"`
	Result    json.RawMessage `json:"result"`
	Error     *string         `json:"error"`
	Retryable bool            `json:"retryable"`
	Progress  json.RawMessage `json:"progress,omitempty"`
}

func CheckObject(value json.RawMessage, limit int) error {
	if len(value) == 0 || string(value) == "null" {
		return nil
	}
	if len(value) > limit || value[0] != '{' || !json.Valid(value) {
		return Invalid(fmt.Sprintf("expected a JSON object within %d bytes", limit))
	}
	return nil
}
