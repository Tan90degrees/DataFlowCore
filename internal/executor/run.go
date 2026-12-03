package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
	"golang.org/x/sync/semaphore"
)

type Input struct {
	Path       string
	SHA        string
	Output     string
	Root       string
	Step       string
	Parameters model.Object
	Resources  *model.Resources
	Runtime    *Runtime
	Report     func(int, int, string)
}

type Operator func(context.Context, Input, map[string]model.Object) (model.Object, error)
type Permanent struct{ ErrorText string }

func (e *Permanent) Error() string        { return e.ErrorText }
func PermanentError(message string) error { return &Permanent{message} }

type Runtime struct {
	Root          string
	Budget        *Budget
	HTTP          *http.Client
	Requests      *semaphore.Weighted
	EmbedRequests *semaphore.Weighted
	OCRLimit      int
	PDFLibrary    string
	Operators     map[string]Operator
}

type StepStatus struct {
	State     string           `json:"state"`
	Workload  string           `json:"workload,omitempty"`
	Resources *model.Resources `json:"resources,omitempty"`
	Complete  int              `json:"completed,omitempty"`
	Total     int              `json:"total,omitempty"`
	Message   string           `json:"message,omitempty"`
	Error     string           `json:"error,omitempty"`
	Started   float64          `json:"started_at,omitempty"`
	Finished  float64          `json:"finished_at,omitempty"`
	Duration  float64          `json:"duration_seconds,omitempty"`
}

type Progress struct {
	mu      sync.Mutex
	steps   map[string]StepStatus
	started time.Time
	state   string
}

func NewProgress(nodes []model.Step) *Progress {
	p := &Progress{steps: map[string]StepStatus{}, started: time.Now(), state: "RUNNING"}
	for _, node := range nodes {
		p.steps[node.ID] = StepStatus{State: "PENDING", Workload: node.Workload, Resources: node.Resources}
	}
	return p
}
func timestamp() float64 { return float64(time.Now().UnixNano()) / 1e9 }
func (p *Progress) step(id string, update func(*StepStatus)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	old := p.steps[id]
	update(&old)
	p.steps[id] = old
}
func (p *Progress) finish(state string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = state
	for id, item := range p.steps {
		if item.State == "PENDING" {
			item.State = "SKIPPED"
		}
		if item.State == "RUNNING" || item.State == "WAITING_RESOURCES" {
			item.State = "CANCELLED"
		}
		p.steps[id] = item
	}
}
func (p *Progress) JSON(b *Budget) json.RawMessage {
	p.mu.Lock()
	defer p.mu.Unlock()
	completed := 0
	fraction := 0.0
	for _, step := range p.steps {
		if step.State == "SUCCEEDED" {
			completed++
			fraction++
		} else if step.Total > 0 && step.State == "RUNNING" {
			fraction += min(1, float64(step.Complete)/float64(step.Total))
		}
	}
	result := model.Object{"state": p.state, "steps": p.steps, "completed_steps": completed, "total_steps": len(p.steps), "fraction": fraction / float64(max(1, len(p.steps))), "updated_at": timestamp(), "elapsed_seconds": time.Since(p.started).Seconds(), "scheduler": b.Snapshot()}
	data, err := json.Marshal(result)
	if err == nil && len(data) > 256_000 {
		states := map[string]model.Object{}
		for id, step := range p.steps {
			states[id] = model.Object{"state": step.State}
		}
		result["steps"] = states
		data, _ = json.Marshal(result)
	}
	return data
}

func (r *Runtime) Run(ctx context.Context, a model.Assignment, p *Progress) (result json.RawMessage, err error) {
	defer func() {
		state := "SUCCEEDED"
		if err != nil {
			state = "FAILED"
		}
		if ctx.Err() != nil {
			state = "CANCELLED"
		}
		p.finish(state)
	}()
	spec := a.Spec
	source, err := model.UnderRoot(r.Root, spec.Input)
	if err != nil {
		return nil, err
	}
	sha, err := model.FileSHA(ctx, source)
	if errors.Is(err, os.ErrNotExist) {
		return nil, PermanentError("input file is missing")
	}
	if err != nil {
		return nil, err
	}
	if spec.SHA != "" && sha != spec.SHA {
		return nil, PermanentError("input file changed since submission")
	}
	output, err := model.UnderRoot(r.Root, filepath.Join("outputs", a.Task, a.Attempt))
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(output, 0755); err != nil {
		return nil, err
	}
	if spec.Scheduling == "task" {
		release, err := r.Budget.Acquire(ctx, spec.CPU, spec.Memory, false)
		if err != nil {
			return nil, err
		}
		defer release()
	}
	in := Input{Path: source, SHA: sha, Output: output, Root: r.Root, Runtime: r, Parameters: spec.Params}
	values, err := r.execute(ctx, spec, in, p)
	if err != nil {
		return nil, err
	}
	later, err := model.FileSHA(ctx, source)
	if err != nil {
		return nil, err
	}
	if later != sha {
		return nil, PermanentError("input file changed during execution")
	}
	files := []model.Object{}
	err = filepath.WalkDir(output, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return PermanentError("output symlinks are not supported")
		}
		rel, err := filepath.Rel(output, path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		hash, err := model.FileSHA(ctx, path)
		if err != nil {
			return err
		}
		files = append(files, model.Object{"path": filepath.ToSlash(rel), "bytes": info.Size(), "sha256": hash})
		return nil
	})
	if err != nil {
		return nil, err
	}
	result, err = json.Marshal(model.Object{"steps": values, "files": files, "output_dir": output, "input_sha256": sha, "runtime": model.Object{"language": "go", "version": runtime.Version(), "execution_model": "goroutines", "pid": os.Getpid()}})
	if len(result) > 720_000 {
		return nil, PermanentError("combined result too large")
	}
	return result, err
}

type outcome struct {
	id    string
	value model.Object
	data  json.RawMessage
	err   error
}

func (r *Runtime) execute(parent context.Context, spec model.Spec, in Input, p *Progress) (map[string]json.RawMessage, error) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	values := map[string]model.Object{}
	serialized := map[string]json.RawMessage{}
	readers := map[string]int{}
	byID := map[string]model.Step{}
	remaining := map[string]int{}
	dependents := map[string][]string{}
	var ready []string
	for _, node := range spec.Steps {
		byID[node.ID] = node
		remaining[node.ID] = len(node.Depends)
		for _, dep := range node.Depends {
			dependents[dep] = append(dependents[dep], node.ID)
			readers[dep]++
		}
		if len(node.Depends) == 0 {
			ready = append(ready, node.ID)
		}
	}
	completed := make(chan outcome, len(spec.Steps))
	var failure error
	resultBytes := 0
	running := 0
	cpuLive, ioLive := 0, 0
	for len(ready) > 0 || running > 0 {
		if ctx.Err() != nil && failure == nil {
			failure = ctx.Err()
		}
		if failure != nil {
			ready = nil
		}
		for i := 0; i < len(ready); {
			id := ready[i]
			node := byID[id]
			ioNode := node.Workload == "io"
			if (ioNode && ioLive >= spec.IOWorkers) || (!ioNode && cpuLive >= spec.DAGWorkers) {
				i++
				continue
			}
			ready = slices.Delete(ready, i, i+1)
			inputs := map[string]model.Object{}
			for _, dep := range node.Depends {
				inputs[dep] = values[dep]
				readers[dep]--
				if readers[dep] == 0 {
					delete(values, dep)
				}
			}
			if ioNode {
				ioLive++
			} else {
				cpuLive++
			}
			running++
			go func() {
				value, data, err := r.runStep(ctx, in, node, inputs, p)
				completed <- outcome{id, value, data, err}
			}()
		}
		if running == 0 {
			break
		}
		item := <-completed
		running--
		if byID[item.id].Workload == "io" {
			ioLive--
		} else {
			cpuLive--
		}
		if item.err == nil && resultBytes+len(item.data) > 720_000 {
			item.err = PermanentError("combined result too large; return file references")
		}
		if item.err != nil {
			if failure == nil {
				failure = item.err
				cancel()
			}
			continue
		}
		if failure != nil {
			continue
		}
		resultBytes += len(item.data)
		serialized[item.id] = item.data
		if readers[item.id] > 0 {
			values[item.id] = item.value
		}
		for _, next := range dependents[item.id] {
			remaining[next]--
			if remaining[next] == 0 {
				ready = append(ready, next)
			}
		}
	}
	if failure != nil {
		return nil, failure
	}
	return serialized, parent.Err()
}

func (r *Runtime) runStep(ctx context.Context, in Input, node model.Step, deps map[string]model.Object, p *Progress) (result model.Object, data json.RawMessage, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("operator %s panicked: %v", node.ID, v)
		}
		p.step(node.ID, func(s *StepStatus) {
			s.State = "SUCCEEDED"
			s.Finished = timestamp()
			if s.Started != 0 {
				s.Duration = s.Finished - s.Started
			}
			if err != nil {
				s.State = "FAILED"
				s.Error = short(err.Error(), 4000)
			}
			if ctx.Err() != nil {
				s.State = "CANCELLED"
			}
		})
	}()
	fn := r.Operators[node.Callable]
	if fn == nil {
		return nil, nil, PermanentError("operator is not registered in this Go worker: " + node.Callable)
	}
	if node.Resources != nil {
		p.step(node.ID, func(s *StepStatus) { s.State = "WAITING_RESOURCES" })
		release, err := r.Budget.Acquire(ctx, node.Resources.CPU, node.Resources.Memory, node.Workload == "io")
		if err != nil {
			return nil, nil, err
		}
		defer release()
	}
	if err = ctx.Err(); err != nil {
		return nil, nil, err
	}
	params := make(model.Object, len(in.Parameters)+len(node.Params))
	for k, v := range in.Parameters {
		params[k] = v
	}
	for k, v := range node.Params {
		params[k] = v
	}
	in.Step, in.Parameters, in.Resources = node.ID, params, node.Resources
	in.Report = func(done, total int, message string) {
		p.step(node.ID, func(s *StepStatus) { s.Complete, s.Total, s.Message = done, total, short(message, 2000) })
	}
	p.step(node.ID, func(s *StepStatus) { s.State, s.Started = "RUNNING", timestamp() })
	result, err = fn(ctx, in, deps)
	if err != nil {
		return nil, nil, err
	}
	data, err = json.Marshal(result)
	if len(data) > 262144 {
		return nil, nil, PermanentError("step result too large; return a file reference instead")
	}
	return result, data, err
}

func short(text string, n int) string {
	if len(text) > n {
		return text[:n]
	}
	return text
}
func CopyLimited(r io.Reader, n int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, n+1))
	if int64(len(data)) > n {
		return nil, PermanentError("response exceeds size limit")
	}
	return data, err
}
