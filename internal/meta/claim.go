package meta

import (
	"context"
	"fmt"
	"strings"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

func (s *Store) Claim(ctx context.Context, session, id string) (out *model.Assignment, err error) {
	if id == "" || len(id) > 200 {
		return nil, model.Invalid("invalid claim id")
	}
	err = s.write(ctx, func(q req) error {
		w, err := workerRow(q, session)
		if err != nil {
			return err
		}
		now, err := q.now()
		if err != nil {
			return err
		}
		batch, err := s.claimBatch(q, w, session, []string{id}, now)
		if err != nil {
			return err
		}
		if item := batch[0]; item.Status != 0 {
			return &model.Fault{Status: item.Status, Message: item.Error}
		}
		out = batch[0].Assignment
		return nil
	})
	return
}

func (s *Store) claimBatch(q req, worker model.Object, session string, ids []string, now float64) ([]ClaimResult, error) {
	results := make([]ClaimResult, 0, len(ids))
	if len(ids) == 0 {
		return results, nil
	}

	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	rows, err := q.rows("SELECT id,task_id,worker_session,token,claim_id,number,lease_until,deadline FROM attempts WHERE claim_id IN ("+
		strings.Repeat("?,", len(ids)-1)+"?)", args...)
	if err != nil {
		return nil, err
	}
	previous := make(map[string]model.Object, len(rows))
	for _, row := range rows {
		previous[text(row["claim_id"])] = row
	}

	// Capacity and eligibility only shrink during this write transaction.
	// Replays must still be handled after claims run out of eligible work.
	var capacity *claimCapacity
	for _, id := range ids {
		item := ClaimResult{ID: id}
		if old := previous[id]; old != nil {
			assignment, err := replayClaim(q, old, session, now)
			if err != nil {
				status := model.Status(err)
				if status >= 500 {
					return nil, err
				}
				item.Status, item.Error = status, err.Error()
			} else {
				item.Assignment = assignment
			}
		} else {
			if capacity == nil {
				capacity, err = s.claimCapacity(q, worker, session, now)
				if err != nil {
					return nil, err
				}
			}
			if capacity.slots > 0 {
				item.Assignment, err = s.claimNext(q, worker, session, id, now, capacity)
				if err != nil {
					return nil, err
				}
			}
		}
		results = append(results, item)
	}
	return results, nil
}

func replayClaim(q req, old model.Object, session string, now float64) (*model.Assignment, error) {
	if old["worker_session"] != session {
		return nil, model.Conflict("claim id belongs to another worker")
	}
	ident := model.Identity{Task: text(old["task_id"]), Attempt: text(old["id"]), Session: session, Token: text(old["token"])}
	task, _, err := valid(q, ident, now)
	if err != nil {
		return nil, err
	}
	spec, err := storedSpec(task)
	if err != nil {
		return nil, err
	}
	return &model.Assignment{Task: ident.Task, Attempt: ident.Attempt, Token: ident.Token, Number: integer(old["number"]), Spec: spec, Lease: min(number(old["lease_until"]), number(old["deadline"])) - now}, nil
}

type claimCapacity struct {
	slots                            int
	cpu, memory, freeCPU, freeMemory float64
}

func resourceExpressions(q req) (mode, cpu, memory string) {
	mode = "COALESCE((" + q.field("scheduling") + "),'task')"
	cpu = "CAST((" + q.field("cpu") + ") AS DOUBLE PRECISION)"
	memory = "CAST((" + q.field("memory_mb") + ") AS DOUBLE PRECISION)"
	return
}

func (s *Store) claimCapacity(q req, w model.Object, session string, now float64) (*claimCapacity, error) {
	capacity := &claimCapacity{}
	if integer(w["draining"]) != 0 || now-number(w["last_seen"]) > s.lease {
		return capacity, nil
	}
	stop, err := paused(q)
	if err != nil || stop {
		return capacity, err
	}
	mode, cpu, memory := resourceExpressions(q)
	load, err := q.one(fmt.Sprintf(`SELECT COUNT(*) AS n,
  COALESCE(SUM(CASE WHEN %s='task' THEN %s ELSE 0 END),0) AS cpu,
  COALESCE(SUM(CASE WHEN %s='task' THEN %s ELSE 0 END),0) AS mem
  FROM attempts a JOIN tasks t ON t.id=a.task_id
  WHERE a.worker_session=? AND a.state IN ('RUNNING','STOPPING')`, mode, cpu, mode, memory), session)
	if err != nil {
		return nil, err
	}
	capacity.slots = integer(w["slots"]) - integer(load["n"])
	capacity.cpu, capacity.memory = number(w["cpu"]), number(w["memory_mb"])
	capacity.freeCPU = capacity.cpu - number(load["cpu"])
	capacity.freeMemory = capacity.memory - number(load["mem"])
	return capacity, nil
}

func (s *Store) claimNext(q req, w model.Object, session, id string, now float64, capacity *claimCapacity) (*model.Assignment, error) {
	mode, cpu, memory := resourceExpressions(q)
	query := fmt.Sprintf(`SELECT * FROM tasks WHERE state='QUEUED' AND available_at<=?
  AND (%s)=? AND (%s)=?
  AND %s<=CASE WHEN %s='task' THEN CAST(? AS DOUBLE PRECISION) ELSE CAST(? AS DOUBLE PRECISION) END
  AND %s<=CASE WHEN %s='task' THEN CAST(? AS DOUBLE PRECISION) ELSE CAST(? AS DOUBLE PRECISION) END
  ORDER BY created_at,id LIMIT 1`, q.field("pool"), q.field("runtime_version"), cpu, mode, memory, mode)
	task, err := q.one(query, now, w["pool"], w["runtime_version"], capacity.freeCPU, capacity.cpu, capacity.freeMemory, capacity.memory)
	if err != nil {
		return nil, err
	}
	if task == nil {
		capacity.slots = 0
		return nil, nil
	}
	spec, err := storedSpec(task)
	if err != nil {
		return nil, err
	}
	aid, token, tid := model.ID(), model.ID(), text(task["id"])
	ordinal := integer(task["attempt_count"]) + 1
	lease := min(s.lease, spec.Timeout)
	if err = q.run("INSERT INTO attempts (id,task_id,number,worker_session,token,claim_id,state,started_at,lease_until,deadline,progress) VALUES (?,?,?,?,?,?,'RUNNING',?,?,?,'{}')", aid, tid, ordinal, session, token, id, now, now+lease, now+spec.Timeout); err != nil {
		return nil, err
	}
	if err = q.run("UPDATE tasks SET state='RUNNING',current_attempt=?,attempt_count=?,updated_at=?,error=NULL WHERE id=?", aid, ordinal, now, tid); err != nil {
		return nil, err
	}
	if err = event(q, tid, aid, "assigned", model.Object{"worker_session": session}, now); err != nil {
		return nil, err
	}
	capacity.slots--
	if spec.Scheduling == "task" {
		capacity.freeCPU -= spec.CPU
		capacity.freeMemory -= float64(spec.Memory)
	}
	return &model.Assignment{Task: tid, Attempt: aid, Token: token, Number: ordinal, Spec: spec, Lease: lease}, nil
}
