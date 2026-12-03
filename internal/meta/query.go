package meta

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

type Pulse struct {
	Session   string          `json:"session_id"`
	Draining  bool            `json:"draining"`
	Telemetry json.RawMessage `json:"telemetry,omitempty"`
	Renewals  []model.Renewal `json:"renewals"`
	Claims    []string        `json:"claims"`
}
type RenewalResult struct {
	Attempt string `json:"aid"`
	Lease
	Status int    `json:"status,omitempty"`
	Error  string `json:"error,omitempty"`
}
type ClaimResult struct {
	ID         string            `json:"claim_id"`
	Assignment *model.Assignment `json:"assignment"`
	Status     int               `json:"status,omitempty"`
	Error      string            `json:"error,omitempty"`
}
type PulseResult struct {
	Draining bool            `json:"draining"`
	Renewals []RenewalResult `json:"renewals"`
	Claims   []ClaimResult   `json:"claims"`
}

func (s *Store) Pulse(ctx context.Context, p Pulse) (out PulseResult, err error) {
	if len(p.Claims) > 32 || len(p.Renewals) > 32 {
		return out, model.Invalid("pulse is limited to 32 claims and renewals")
	}
	if err = model.CheckObject(p.Telemetry, 16384); err != nil {
		return
	}
	seen := map[string]bool{}
	for _, id := range p.Claims {
		if id == "" || len(id) > 200 || seen[id] {
			return out, model.Invalid("invalid or duplicate claim id")
		}
		seen[id] = true
	}
	for _, r := range p.Renewals {
		if r.Attempt == "" || r.Task == "" || r.Token == "" {
			return out, model.Invalid("invalid renewal identity")
		}
		if err = model.CheckObject(r.Progress, 262144); err != nil {
			return
		}
	}
	out.Renewals = []RenewalResult{}
	out.Claims = []ClaimResult{}
	err = s.write(ctx, func(q req) error {
		w, err := workerRow(q, p.Session)
		if err != nil {
			return err
		}
		now, err := q.now()
		if err != nil {
			return err
		}
		out.Draining = p.Draining || integer(w["draining"]) != 0
		draining := 0
		if out.Draining {
			draining = 1
		}
		if err = q.run("UPDATE workers SET last_seen=?,draining=?,telemetry=COALESCE(?,telemetry) WHERE session_id=?", now, draining, nullable(p.Telemetry), p.Session); err != nil {
			return err
		}
		w["last_seen"], w["draining"] = now, draining
		for _, r := range p.Renewals {
			r.Session = p.Session
			l, err := s.renew(q, r, now)
			item := RenewalResult{Attempt: r.Attempt, Lease: l}
			if err != nil {
				status := model.Status(err)
				if status >= 500 {
					return err
				}
				item.Status, item.Error = status, err.Error()
			}
			out.Renewals = append(out.Renewals, item)
		}
		for _, id := range p.Claims {
			a, err := s.claim(q, w, p.Session, id, now)
			item := ClaimResult{ID: id, Assignment: a}
			if err != nil {
				status := model.Status(err)
				if status >= 500 {
					return err
				}
				item.Status, item.Error = status, err.Error()
			}
			out.Claims = append(out.Claims, item)
		}
		return nil
	})
	return
}

func (s *Store) Get(ctx context.Context, id, selected string) (model.Object, error) {
	q := s.read(ctx)
	task, err := q.one("SELECT * FROM tasks WHERE id=?", id)
	if err != nil {
		return nil, err
	}
	if task == nil {
		return nil, model.Missing("unknown task")
	}
	rows, err := q.rows("SELECT * FROM attempts WHERE task_id=? ORDER BY number", id)
	if err != nil {
		return nil, err
	}
	found := selected == ""
	for _, a := range rows {
		delete(a, "token")
		delete(a, "completion_hash")
		delete(a, "claim_id")
		if a["id"] == task["current_attempt"] || a["id"] == selected {
			a["progress"] = raw(a["progress"])
			a["result"] = raw(a["result"])
		} else {
			delete(a, "progress")
			delete(a, "result")
		}
		found = found || a["id"] == selected
	}
	if !found {
		return nil, model.Missing("unknown attempt")
	}
	task["attempts"] = rows
	return publicTask(task)
}

func (s *Store) Tasks(ctx context.Context, limit int, token, state, pool string, summary bool) (model.Object, error) {
	if limit < 1 || limit > 100 || (!summary && limit > 10) {
		return nil, model.Invalid("invalid page size")
	}
	q := s.read(ctx)
	where := []string{}
	args := []any{}
	if state != "" {
		if !active(state) && !terminal(state) && state != "QUEUED" {
			return nil, model.Invalid("invalid task state filter")
		}
		where = append(where, "state=?")
		args = append(args, state)
	}
	if pool != "" {
		where = append(where, "("+q.field("pool")+")=?")
		args = append(args, pool)
	}
	if token != "" {
		if len(token) > 500 {
			return nil, model.Invalid("invalid cursor")
		}
		data, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(token, "="))
		if err != nil {
			return nil, model.Invalid("invalid cursor")
		}
		var point []json.RawMessage
		var created float64
		var id string
		if err = json.Unmarshal(data, &point); err != nil || len(point) != 2 || json.Unmarshal(point[0], &created) != nil || json.Unmarshal(point[1], &id) != nil || id == "" || len(id) > 100 || created < 0 || created > 1e15 {
			return nil, model.Invalid("invalid cursor")
		}
		where = append(where, "(created_at<? OR (created_at=? AND id<?))")
		args = append(args, created, created, id)
	}
	cols := "*"
	if summary {
		cols = "id,state,attempt_count,current_attempt,available_at,created_at,updated_at,error," + q.field("pool") + " AS pool," + q.field("name") + " AS name, COALESCE((" + q.field("scheduling") + "),'task') AS scheduling, CAST((" + q.field("cpu") + ") AS DOUBLE PRECISION) AS placement_cpu, CAST((" + q.field("memory_mb") + ") AS DOUBLE PRECISION) AS placement_memory"
	}
	query := "SELECT " + cols + " FROM tasks"
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	rows, err := q.rows(query+" ORDER BY created_at DESC,id DESC LIMIT ?", append(args, limit+1)...)
	if err != nil {
		return nil, err
	}
	var next any
	if len(rows) > limit {
		rows = rows[:limit]
		last := rows[limit-1]
		data, _ := json.Marshal([]any{last["created_at"], last["id"]})
		next = base64.URLEncoding.EncodeToString(data)
	}
	if summary {
		for _, row := range rows {
			row["placement"] = model.Object{"cpu": row["placement_cpu"], "memory_mb": row["placement_memory"]}
			delete(row, "placement_cpu")
			delete(row, "placement_memory")
		}
	} else {
		for i, row := range rows {
			rows[i], err = publicTask(row)
			if err != nil {
				return nil, err
			}
		}
	}
	return model.Object{"tasks": rows, "next_cursor": next}, nil
}

func (s *Store) Statuses(ctx context.Context, ids []string) (model.Object, error) {
	if len(ids) < 1 || len(ids) > 100 {
		return nil, model.Invalid("provide 1..100 task IDs")
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	q := s.read(ctx)
	rows, err := q.rows("SELECT t.id,t.state,t.attempt_count,t.current_attempt,t.created_at,t.updated_at,t.error,a.progress FROM tasks t LEFT JOIN attempts a ON a.id=t.current_attempt WHERE t.id IN ("+strings.TrimRight(strings.Repeat("?,", len(ids)), ",")+")", args...)
	if err != nil {
		return nil, err
	}
	indexed := map[string]model.Object{}
	for _, row := range rows {
		row["progress"] = raw(row["progress"])
		indexed[text(row["id"])] = row
	}
	found, missing := []model.Object{}, []string{}
	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		if row := indexed[id]; row != nil {
			found = append(found, row)
		} else {
			missing = append(missing, id)
		}
	}
	return model.Object{"tasks": found, "missing": missing}, nil
}

func (s *Store) Events(ctx context.Context, id string) ([]model.Object, error) {
	q := s.read(ctx)
	exists, err := q.one("SELECT id FROM tasks WHERE id=?", id)
	if err != nil {
		return nil, err
	}
	if exists == nil {
		return nil, model.Missing("unknown task")
	}
	rows, err := q.rows("SELECT * FROM events WHERE task_id=? ORDER BY created_at DESC,id DESC LIMIT 200", id)
	slices.Reverse(rows)
	for _, row := range rows {
		row["payload"] = raw(row["payload"])
	}
	return rows, err
}

func (s *Store) Workers(ctx context.Context) ([]model.Object, error) {
	q := s.read(ctx)
	now, err := q.now()
	if err != nil {
		return nil, err
	}
	rows, err := q.rows("SELECT w.*, (SELECT COUNT(*) FROM attempts a WHERE a.worker_session=w.session_id AND a.state IN ('RUNNING','STOPPING')) AS active_tasks FROM workers w ORDER BY last_seen DESC,session_id")
	for _, row := range rows {
		row["draining"] = integer(row["draining"]) != 0
		row["online"] = now-number(row["last_seen"]) <= s.lease
		row["telemetry_age_seconds"] = max(0, now-number(row["last_seen"]))
		row["free_slots"] = max(0, integer(row["slots"])-integer(row["active_tasks"]))
		var info model.Object
		if json.Unmarshal([]byte(text(row["telemetry"])), &info) == nil {
			row["runtime"] = info["runtime"]
			row["scheduler"] = info["scheduler"]
		}
		delete(row, "telemetry")
	}
	return rows, err
}

func (s *Store) counts(ctx context.Context, table string) (map[string]int, error) {
	rows, err := s.read(ctx).rows("SELECT state,COUNT(*) AS n FROM " + table + " GROUP BY state")
	out := map[string]int{}
	for _, row := range rows {
		out[text(row["state"])] = integer(row["n"])
	}
	return out, err
}
func (s *Store) Overview(ctx context.Context) (model.Object, error) {
	counts, err := s.counts(ctx, "tasks")
	if err != nil {
		return nil, err
	}
	stop, err := s.Paused(ctx)
	return model.Object{"task_counts": counts, "version": model.Version, "runtime_version": model.RuntimeVersion, "paused": stop}, err
}
func (s *Store) State(ctx context.Context) (model.Object, error) {
	q := s.read(ctx)
	row, err := q.one("SELECT (SELECT COUNT(*) FROM tasks WHERE state IN ('QUEUED','RUNNING','STOPPING')) AS unfinished_tasks, (SELECT COUNT(*) FROM attempts WHERE state IN ('RUNNING','STOPPING')) AS active_attempts")
	if err != nil {
		return nil, err
	}
	row["paused"], err = paused(q)
	row["max_unfinished_tasks"] = s.maxActive
	backend := "sqlite"
	if s.postgres {
		backend = "postgres"
	}
	row["database"] = model.Object{"backend": backend, "pool": s.db.Stats()}
	return row, err
}
func (s *Store) Metrics(ctx context.Context) (string, error) {
	var b strings.Builder
	for _, table := range []string{"tasks", "attempts"} {
		counts, err := s.counts(ctx, table)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "# TYPE dataflow_%s gauge\n", table)
		for _, state := range []string{"QUEUED", "RUNNING", "STOPPING", "SUCCEEDED", "FAILED", "CANCELLED", "LOST"} {
			fmt.Fprintf(&b, "dataflow_%s{state=%q} %d\n", table, state, counts[state])
		}
	}
	q := s.read(ctx)
	now, err := q.now()
	if err != nil {
		return "", err
	}
	oldest, err := q.one("SELECT MIN(created_at) AS oldest FROM tasks WHERE state='QUEUED'")
	if err != nil {
		return "", err
	}
	age := 0.0
	if oldest["oldest"] != nil {
		age = max(0, now-number(oldest["oldest"]))
	}
	fmt.Fprintf(&b, "dataflow_oldest_queue_seconds %g\n", age)
	workers, err := s.Workers(ctx)
	if err != nil {
		return "", err
	}
	count, slots, free := 0, 0, 0
	for _, row := range workers {
		if row["online"] == true {
			count++
			slots += integer(row["slots"])
			free += integer(row["free_slots"])
		}
	}
	fmt.Fprintf(&b, "dataflow_online_workers %d\ndataflow_worker_slots %d\ndataflow_free_worker_slots %d\n", count, slots, free)
	stop, err := s.Paused(ctx)
	if err != nil {
		return "", err
	}
	if stop {
		b.WriteString("dataflow_paused 1\n")
	} else {
		b.WriteString("dataflow_paused 0\n")
	}
	return b.String(), nil
}
