package executor

import (
	"context"
	"sync"
	"time"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

type reservation struct {
	cpu, memory, io int
	ready           chan struct{}
	since           time.Time
	granted         bool
}
type Budget struct {
	mu                             sync.Mutex
	cpu, memory, io, active        int
	limitCPU, limitMemory, limitIO int
	aging                          time.Duration
	queue                          []*reservation
}

func NewBudget(cpu, memory, io int, aging time.Duration) *Budget {
	return &Budget{limitCPU: cpu * 1000, limitMemory: memory, limitIO: io, aging: aging}
}

func (b *Budget) schedule() {
	for len(b.queue) > 0 {
		index := -1
		for i, p := range b.queue {
			if b.cpu+p.cpu <= b.limitCPU && b.memory+p.memory <= b.limitMemory && b.io+p.io <= b.limitIO {
				index = i
				break
			}
			if time.Since(p.since) >= b.aging {
				break
			}
		}
		if index == -1 {
			return
		}
		p := b.queue[index]
		b.remove(index)
		b.cpu += p.cpu
		b.memory += p.memory
		b.io += p.io
		b.active++
		p.granted = true
		close(p.ready)
	}
}

func (b *Budget) remove(i int) {
	copy(b.queue[i:], b.queue[i+1:])
	b.queue[len(b.queue)-1] = nil
	b.queue = b.queue[:len(b.queue)-1]
}

func (b *Budget) Acquire(ctx context.Context, cpu float64, memory int, io bool) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p := &reservation{cpu: int(cpu*1000 + 0.5), memory: memory, ready: make(chan struct{}), since: time.Now()}
	if io {
		p.io = 1
	}
	if p.cpu > b.limitCPU || memory > b.limitMemory || p.io > b.limitIO {
		return nil, model.Invalid("operator exceeds worker capacity")
	}
	b.mu.Lock()
	b.queue = append(b.queue, p)
	b.schedule()
	b.mu.Unlock()
	release := func() {
		b.mu.Lock()
		b.cpu -= p.cpu
		b.memory -= p.memory
		b.io -= p.io
		b.active--
		b.schedule()
		b.mu.Unlock()
	}
	select {
	case <-p.ready:
		if err := ctx.Err(); err != nil {
			release()
			return nil, err
		}
		return release, nil
	case <-ctx.Done():
		b.mu.Lock()
		if p.granted {
			b.cpu -= p.cpu
			b.memory -= p.memory
			b.io -= p.io
			b.active--
		} else {
			for i, item := range b.queue {
				if item == p {
					b.remove(i)
					break
				}
			}
		}
		b.schedule()
		b.mu.Unlock()
		return nil, ctx.Err()
	}
}
func (b *Budget) Snapshot() model.Object {
	b.mu.Lock()
	defer b.mu.Unlock()
	reason := map[string]int{"cpu": 0, "memory": 0, "io_concurrency": 0, "aging": 0}
	var protected any
	oldest := 0.0
	for _, p := range b.queue {
		wait := time.Since(p.since)
		oldest = max(oldest, wait.Seconds())
		if b.cpu+p.cpu > b.limitCPU {
			reason["cpu"]++
		}
		if b.memory+p.memory > b.limitMemory {
			reason["memory"]++
		}
		if b.io+p.io > b.limitIO {
			reason["io_concurrency"]++
		}
		if protected != nil {
			reason["aging"]++
		}
		if wait >= b.aging && protected == nil {
			protected = model.Object{"cpu": float64(p.cpu) / 1000, "memory_mb": p.memory, "io_operators": p.io}
		}
	}
	return model.Object{"cpu": float64(b.cpu) / 1000, "memory_mb": b.memory, "active_operators": b.active, "waiting_operators": len(b.queue), "io_operators": b.io, "io_concurrency": b.limitIO, "policy": "backfill_with_aging", "oldest_wait_seconds": oldest, "waiting_by_reason": reason, "protected_resources": protected}
}
