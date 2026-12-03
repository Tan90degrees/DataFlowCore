package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tan90degrees/DataFlowCore/internal/client"
	"github.com/Tan90degrees/DataFlowCore/internal/executor"
	"github.com/Tan90degrees/DataFlowCore/internal/meta"
	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

type Worker struct {
	Registration model.Registration
	Client       client.Client
	Runtime      *executor.Runtime
	Interval     time.Duration
	Grace        time.Duration
	Fatal        func(error)
	lastPulse    atomic.Int64
	isDraining   atomic.Bool
}

type job struct {
	assignment model.Assignment
	progress   *executor.Progress
	renew      chan time.Time
	stop       chan struct{}
	done       chan struct{}
	watchDone  chan struct{}
}

func (j *job) extend(deadline time.Time) {
	// One sender. Replace an older update before waking the watchdog.
	select {
	case <-j.renew:
	default:
	}
	select {
	case j.renew <- deadline:
	case <-j.watchDone:
	}
}

func (w *Worker) Ready() bool {
	last := w.lastPulse.Load()
	return last != 0 && !w.isDraining.Load() && time.Since(time.Unix(0, last)) < max(3*time.Second, w.Interval*3)
}

func (w *Worker) Run(ctx context.Context) error {
	if w.Interval <= 0 || w.Grace <= 0 {
		return model.Invalid("worker interval and stop grace must be positive")
	}
	if err := w.Registration.Validate(); err != nil {
		return err
	}
	var registration struct {
		Lease float64 `json:"lease_seconds"`
	}
	for {
		err := w.request(ctx, "register", w.Registration, &registration)
		if err == nil {
			break
		}
		if model.Status(err) < 500 {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(w.Interval):
		}
	}
	if registration.Lease <= 0 {
		return fmt.Errorf("controller sent an invalid lease")
	}
	period := min(w.Interval, model.Seconds(registration.Lease/4))
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	jobs := map[string]*job{}
	completed := make(chan string, w.Registration.Slots)
	pending := []string{}
	draining := false
	var group sync.WaitGroup
	defer group.Wait()
	var failed bool
	for {
		for len(pending) < min(32, w.Registration.Slots-len(jobs)) && !draining {
			pending = append(pending, model.ID())
		}
		ids := make([]string, 0, len(jobs))
		for id := range jobs {
			ids = append(ids, id)
		}
		rotate := 0
		if len(ids) > 0 {
			rotate = int(time.Now().UnixMilli() % int64(len(ids)))
		}
		if len(ids) > 32 {
			ids = append(ids[rotate:], ids[:rotate]...)
		}
		sent := 0
		// Each pulse stays below the HTTP limit. All turns renew even when optional
		// snapshots are omitted for large DAGs.
		for offset := 0; offset < max(1, len(ids)); offset += 32 {
			req := meta.Pulse{Session: w.Registration.Session, Claims: pending, Draining: draining}
			req.Telemetry, _ = json.Marshal(model.Object{"runtime": runtimeInfo(), "scheduler": w.Runtime.Budget.Snapshot()})
			if offset > 0 {
				req.Claims = nil
			}
			for _, id := range ids[offset:min(offset+32, len(ids))] {
				j := jobs[id]
				payload := j.progress.JSON(w.Runtime.Budget)
				if sent+len(payload) > 850_000 {
					payload = nil
				}
				sent += len(payload)
				req.Renewals = append(req.Renewals, model.Renewal{Identity: j.assignment.Identity(w.Registration.Session), Progress: payload})
			}
			start := time.Now()
			var pulse meta.PulseResult
			err := w.request(ctx, "pulse", req, &pulse)
			if err != nil {
				if !failed && ctx.Err() == nil {
					slog.Warn("worker pulse failed", "error", err)
				}
				failed = true
				break
			}
			failed = false
			w.lastPulse.Store(time.Now().UnixNano())
			draining = draining || pulse.Draining
			w.isDraining.Store(draining)
			for _, item := range pulse.Renewals {
				j := jobs[item.Attempt]
				if j == nil {
					continue
				}
				if item.Status != 0 || item.Cancel {
					select {
					case <-j.stop:
					default:
						close(j.stop)
					}
				} else if item.Seconds > 0 {
					j.extend(start.Add(model.Seconds(item.Seconds)))
				}
			}
			if offset == 0 && len(pending) > 0 {
				kept := pending[:0]
				received := map[string]bool{}
				for _, entry := range pulse.Claims {
					received[entry.ID] = true
					if a := entry.Assignment; a != nil {
						if jobs[a.Attempt] != nil {
							continue
						}
						j := &job{assignment: *a, progress: executor.NewProgress(a.Spec.Steps), renew: make(chan time.Time, 1), stop: make(chan struct{}), done: make(chan struct{}), watchDone: make(chan struct{})}
						jobs[a.Attempt] = j
						group.Add(1)
						go func() {
							defer group.Done()
							w.execute(ctx, j, start.Add(model.Seconds(a.Lease)))
							completed <- a.Attempt
						}()
					}
				}
				for _, id := range pending {
					if !received[id] {
						kept = append(kept, id)
					}
				}
				pending = kept
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case id := <-completed:
			delete(jobs, id)
		case <-ticker.C:
		}
	}
}

func (w *Worker) request(ctx context.Context, command string, input, out any) error {
	return w.Client.Request(ctx, http.MethodPost, "/v1/worker/"+command, "", input, out)
}

var errorLease = errors.New("local execution lease expired")
var errorStopped = errors.New("controller stopped this attempt")

func (w *Worker) execute(parent context.Context, j *job, deadline time.Time) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	go func() {
		defer close(j.watchDone)
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		for ctx.Err() == nil {
			select {
			case <-j.done:
				return
			case <-j.stop:
				cancel(errorStopped)
			case <-parent.Done():
				cancel(parent.Err())
			case <-timer.C:
				cancel(errorLease)
			case next := <-j.renew:
				now := time.Now()
				if !now.Before(deadline) {
					cancel(errorLease)
				} else {
					deadline = next
					timer.Reset(time.Until(next))
				}
			}
		}
		grace := time.NewTimer(w.Grace)
		defer grace.Stop()
		select {
		case <-j.done:
		case <-grace.C:
			w.Fatal(fmt.Errorf("attempt %s did not stop within grace: %w", j.assignment.Attempt, context.Cause(ctx)))
		}
	}()
	result, err := w.Runtime.Run(ctx, j.assignment, j.progress)
	close(j.done)
	<-j.watchDone
	if errors.Is(context.Cause(ctx), errorLease) || parent.Err() != nil {
		return
	}
	completion := model.Completion{Identity: j.assignment.Identity(w.Registration.Session), State: "SUCCEEDED", Result: result, Progress: j.progress.JSON(w.Runtime.Budget)}
	if err != nil {
		completion.State = "FAILED"
		var permanent *executor.Permanent
		completion.Retryable = !errors.As(err, &permanent) && model.Status(err) != 400
		msg := err.Error()
		if len(msg) > 8000 {
			msg = msg[:8000]
		}
		completion.Error = &msg
	}
	if errors.Is(context.Cause(ctx), errorStopped) {
		completion.State = "CANCELLED"
		completion.Result = nil
	}
	for {
		err := w.request(parent, "complete", completion, nil)
		if err == nil || model.Status(err) < 500 {
			return
		}
		select {
		case <-parent.Done():
			return
		case <-time.After(min(w.Interval, time.Second)):
		}
	}
}

func runtimeInfo() model.Object {
	value := model.Object{"language": "go", "version": runtime.Version(), "execution_model": "goroutines", "pid": os.Getpid()}
	if data, err := os.ReadFile("/proc/self/statm"); err == nil {
		if fields := strings.Fields(string(data)); len(fields) > 1 {
			if pages, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				value["sampled_rss_mb"] = float64(pages) * float64(os.Getpagesize()) / (1024 * 1024)
			}
		}
	}
	return value
}
