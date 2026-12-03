package meta

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	_ "embed"
	"github.com/Tan90degrees/DataFlowCore/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	_ "github.com/mattn/go-sqlite3"
)

//go:embed schema.sql
var schema string

var ErrOwnershipLost = errors.New("controller ownership connection was lost")

type Store struct {
	db        *sql.DB
	postgres  bool
	lease     float64
	maxActive int
	owner     *sql.Conn
	lock      *os.File
}

type req struct {
	ctx  context.Context
	exec interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	}
	pg bool
}

func Open(ctx context.Context, dsn string, lease float64, maxActive int, timeout time.Duration) (*Store, error) {
	return open(ctx, dsn, lease, maxActive, timeout, true)
}

func OpenMaintenance(ctx context.Context, dsn string) (*Store, error) {
	return open(ctx, dsn, 30, 10000, 5*time.Second, false)
}

func open(ctx context.Context, dsn string, lease float64, maxActive int, timeout time.Duration, own bool) (*Store, error) {
	if lease < 0.1 || math.IsNaN(lease) || math.IsInf(lease, 0) || maxActive < 0 || timeout < 100*time.Millisecond {
		return nil, model.Invalid("invalid lease or queue limit")
	}
	pg := strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://")
	driver, addr := "pgx", dsn
	var ownership *os.File
	if !pg {
		if !strings.HasPrefix(dsn, "sqlite:///") {
			return nil, model.Invalid("use postgresql:// or sqlite:///path")
		}
		path, err := filepath.Abs(strings.TrimPrefix(dsn, "sqlite:///"))
		if err != nil {
			return nil, err
		}
		if err = os.MkdirAll(filepath.Dir(path), 0750); err != nil {
			return nil, err
		}
		if resolved, e := filepath.EvalSymlinks(path); e == nil {
			path = resolved
		}
		if own {
			ownership, err = os.OpenFile(path+".controller.lock", os.O_CREATE|os.O_RDWR, 0600)
			if err != nil {
				return nil, err
			}
			if err = syscall.Flock(int(ownership.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
				ownership.Close()
				return nil, model.Conflict("another controller owns this metadata namespace")
			}
		}
		driver = "sqlite3"
		addr = (&url.URL{Scheme: "file", Path: path, RawQuery: "_foreign_keys=1&_txlock=immediate&_busy_timeout=" + strconv.FormatInt(timeout.Milliseconds(), 10)}).String()
	}
	var db *sql.DB
	var err error
	if pg {
		config, e := pgx.ParseConfig(addr)
		if e != nil {
			return nil, e
		}
		config.ConnectTimeout = min(5*time.Second, timeout)
		config.RuntimeParams["statement_timeout"] = strconv.FormatInt(timeout.Milliseconds(), 10)
		config.RuntimeParams["lock_timeout"] = strconv.FormatInt(min(2*time.Second, timeout).Milliseconds(), 10)
		db = stdlib.OpenDB(*config)
	} else {
		db, err = sql.Open(driver, addr)
	}
	if err != nil {
		if ownership != nil {
			ownership.Close()
		}
		return nil, err
	}
	s := &Store{db: db, postgres: pg, lease: lease, maxActive: maxActive, lock: ownership}
	success := false
	defer func() {
		if !success {
			s.Close()
		}
	}()
	if pg {
		db.SetMaxOpenConns(17)
		db.SetMaxIdleConns(4)
		if own {
			s.owner, err = db.Conn(ctx)
			if err != nil {
				return nil, err
			}
			var namespace string
			if err = s.owner.QueryRowContext(ctx, "SELECT current_schema()").Scan(&namespace); err != nil {
				return nil, err
			}
			hash, _ := hex.DecodeString(model.Digest([]byte("dataflowcore-controller:" + namespace))[:16])
			var owned bool
			if err = s.owner.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", int64(binary.BigEndian.Uint64(hash))).Scan(&owned); err != nil {
				return nil, err
			}
			if !owned {
				return nil, model.Conflict("another controller owns this metadata namespace")
			}
		}
	} else {
		db.SetMaxOpenConns(1)
	}
	err = s.write(ctx, func(q req) error {
		for _, stmt := range strings.Split(schema, ";") {
			if strings.TrimSpace(stmt) != "" {
				if err := q.run(stmt); err != nil {
					return err
				}
			}
		}
		versions, err := q.rows("SELECT version FROM schema_version")
		if err != nil {
			return err
		}
		if len(versions) == 0 {
			if err = q.run("INSERT INTO schema_version VALUES (1)"); err != nil {
				return err
			}
		} else if len(versions) != 1 || integer(versions[0]["version"]) != 1 {
			return model.Invalid("unsupported database schema version")
		}
		if pg {
			if err = q.run("ALTER TABLE workers ADD COLUMN IF NOT EXISTS telemetry TEXT NOT NULL DEFAULT '{}'"); err != nil {
				return err
			}
		} else {
			cols, err := q.rows("PRAGMA table_info(workers)")
			if err != nil {
				return err
			}
			found := false
			for _, c := range cols {
				found = found || c["name"] == "telemetry"
			}
			if !found {
				if err = q.run("ALTER TABLE workers ADD COLUMN telemetry TEXT NOT NULL DEFAULT '{}'"); err != nil {
					return err
				}
			}
		}
		return q.run(fmt.Sprintf("CREATE INDEX IF NOT EXISTS tasks_routing ON tasks ((%s), (%s), state, available_at, created_at)", q.field("pool"), q.field("runtime_version")))
	})
	if err != nil {
		return nil, err
	}
	success = true
	return s, nil
}

func (s *Store) Close() {
	if s.owner != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		s.owner.ExecContext(ctx, "SELECT pg_advisory_unlock_all()")
		cancel()
		s.owner.Close()
	}
	s.db.Close()
	if s.lock != nil {
		s.lock.Close()
	}
}

func (s *Store) Health(ctx context.Context) error {
	if s.owner != nil {
		var value int
		err := s.owner.QueryRowContext(ctx, "SELECT 1").Scan(&value)
		if errors.Is(err, sql.ErrConnDone) || errors.Is(err, driver.ErrBadConn) {
			return ErrOwnershipLost
		}
		return err
	}
	return s.db.PingContext(ctx)
}
func (s *Store) Lease() float64 { return s.lease }

func (s *Store) write(ctx context.Context, fn func(req) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := req{ctx, tx, s.postgres}
	if s.postgres {
		if err = q.run("SELECT pg_advisory_xact_lock(hashtextextended(current_schema(),441002))"); err != nil {
			return err
		}
	}
	if err = fn(q); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *Store) read(ctx context.Context) req { return req{ctx, s.db, s.postgres} }
func (q req) sql(query string) string {
	if !q.pg {
		return query
	}
	var b strings.Builder
	for i, part := range strings.Split(query, "?") {
		if i != 0 {
			fmt.Fprintf(&b, "$%d", i)
		}
		b.WriteString(part)
	}
	return b.String()
}
func (q req) field(name string) string {
	if q.pg {
		return "spec::jsonb->>'" + name + "'"
	}
	return "json_extract(spec,'$." + name + "')"
}
func (q req) run(query string, args ...any) error {
	_, err := q.exec.ExecContext(q.ctx, q.sql(query), args...)
	return err
}
func (q req) rows(query string, args ...any) ([]model.Object, error) {
	rows, err := q.exec.QueryContext(q.ctx, q.sql(query), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	out := []model.Object{}
	for rows.Next() {
		values := make([]any, len(cols))
		refs := make([]any, len(cols))
		for i := range refs {
			refs[i] = &values[i]
		}
		if err = rows.Scan(refs...); err != nil {
			return nil, err
		}
		record := model.Object{}
		for i, key := range cols {
			if data, ok := values[i].([]byte); ok {
				record[key] = string(data)
			} else {
				record[key] = values[i]
			}
		}
		out = append(out, record)
	}
	return out, rows.Err()
}
func (q req) one(query string, args ...any) (model.Object, error) {
	rows, err := q.rows(query, args...)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return rows[0], nil
}
func (q req) now() (float64, error) {
	query := "SELECT (julianday('now') - 2440587.5) * 86400.0 AS t"
	if q.pg {
		query = "SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision AS t"
	}
	row, err := q.one(query)
	if err != nil {
		return 0, err
	}
	return number(row["t"]), nil
}
func integer(v any) int { return int(number(v)) }
func number(v any) float64 {
	switch n := v.(type) {
	case int:
		return float64(n)
	case int32:
		return float64(n)
	case int64:
		return float64(n)
	case float64:
		return n
	}
	return 0
}
func text(v any) string { s, _ := v.(string); return s }
func raw(v any) any {
	if val, ok := v.(string); ok {
		return json.RawMessage(val)
	}
	return nil
}
func encoded(v any) (string, error) { buf, err := json.Marshal(v); return string(buf), err }
func nullable(v json.RawMessage) any {
	if len(v) == 0 || string(v) == "null" {
		return nil
	}
	return string(v)
}
func active(v any) bool   { return v == "RUNNING" || v == "STOPPING" }
func terminal(v any) bool { return v == "SUCCEEDED" || v == "FAILED" || v == "CANCELLED" }
func event(q req, tid string, aid any, kind string, payload model.Object, now float64) error {
	value, err := encoded(payload)
	if err != nil {
		return err
	}
	return q.run("INSERT INTO events VALUES (?,?,?,?,?,?)", model.ID(), tid, aid, kind, value, now)
}
func paused(q req) (bool, error) {
	row, err := q.one("SELECT value FROM control_settings WHERE key='paused'")
	return row != nil && (row["value"] == "true" || row["value"] == "1"), err
}
func (s *Store) Paused(ctx context.Context) (bool, error) { return paused(s.read(ctx)) }
func (s *Store) Pause(ctx context.Context, value bool) error {
	return s.write(ctx, func(q req) error {
		return q.run("INSERT INTO control_settings(key,value) VALUES ('paused',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", fmt.Sprint(value))
	})
}
func storedSpec(record model.Object) (model.Spec, error) {
	return model.Parse([]byte(text(record["spec"])), true)
}
func publicTask(row model.Object) (model.Object, error) {
	spec, err := storedSpec(row)
	if err != nil {
		return nil, err
	}
	row["spec"] = spec.Public()
	row["result"] = raw(row["result"])
	row["placement"] = model.Resources{CPU: spec.CPU, Memory: spec.Memory}
	row["scheduling"] = spec.Scheduling
	delete(row, "request_hash")
	return row, nil
}

func (s *Store) Submit(ctx context.Context, spec model.Spec, key string, retryOf string) (out model.Object, err error) {
	data, err := encoded(spec)
	if err != nil {
		return nil, err
	}
	hash, err := model.Fingerprint(spec.Public())
	if err != nil {
		return nil, err
	}
	err = s.write(ctx, func(q req) error {
		row, err := q.one("SELECT * FROM tasks WHERE request_key=?", key)
		if err != nil {
			return err
		}
		if row != nil {
			old, err := storedSpec(row)
			if err != nil {
				return err
			}
			oldHash, err := model.Fingerprint(old.Public())
			if err != nil {
				return err
			}
			if oldHash != hash {
				return model.Conflict("idempotency key reused with a different specification")
			}
			out, err = publicTask(row)
			return err
		}
		stopped, err := paused(q)
		if err != nil {
			return err
		}
		if stopped {
			return &model.Fault{Status: 503, Message: "new submissions are paused"}
		}
		if s.maxActive > 0 {
			row, err = q.one("SELECT COUNT(*) AS n FROM tasks WHERE state IN ('QUEUED','RUNNING','STOPPING')")
			if err != nil {
				return err
			}
			if integer(row["n"]) >= s.maxActive {
				return &model.Fault{Status: 429, Message: "unfinished task limit reached"}
			}
		}
		now, err := q.now()
		if err != nil {
			return err
		}
		id := model.ID()
		err = q.run("INSERT INTO tasks (id,request_key,request_hash,spec,state,attempt_count,available_at,created_at,updated_at) VALUES (?,?,?,?,'QUEUED',0,?,?,?)", id, key, hash, data, now, now, now)
		if err != nil {
			return err
		}
		payload := model.Object{}
		if retryOf != "" {
			payload["retry_of"] = retryOf
		}
		if err = event(q, id, nil, "submitted", payload, now); err != nil {
			return err
		}
		row, err = q.one("SELECT * FROM tasks WHERE id=?", id)
		if err != nil {
			return err
		}
		out, err = publicTask(row)
		return err
	})
	return
}

func (s *Store) Register(ctx context.Context, r model.Registration) error {
	if err := r.Validate(); err != nil {
		return err
	}
	return s.write(ctx, func(q req) error {
		old, err := q.one("SELECT * FROM workers WHERE session_id=?", r.Session)
		if err != nil {
			return err
		}
		if old != nil {
			if old["name"] != r.Name || old["pool"] != r.Pool || old["runtime_version"] != r.Version || integer(old["slots"]) != r.Slots || integer(old["cpu"]) != r.CPU || integer(old["memory_mb"]) != r.Memory {
				return model.Conflict("worker session is immutable")
			}
			return nil
		}
		now, err := q.now()
		if err != nil {
			return err
		}
		return q.run("INSERT INTO workers(session_id,name,pool,runtime_version,slots,cpu,memory_mb,last_seen,draining) VALUES (?,?,?,?,?,?,?,?,0)", r.Session, r.Name, r.Pool, r.Version, r.Slots, r.CPU, r.Memory, now)
	})
}

func workerRow(q req, id string) (model.Object, error) {
	row, err := q.one("SELECT * FROM workers WHERE session_id=?", id)
	if err == nil && row == nil {
		return nil, model.Missing("unknown worker session")
	}
	return row, err
}

func (s *Store) Drain(ctx context.Context, session string) (model.Object, error) {
	err := s.write(ctx, func(q req) error {
		if _, err := workerRow(q, session); err != nil {
			return err
		}
		return q.run("UPDATE workers SET draining=1 WHERE session_id=?", session)
	})
	return model.Object{"draining": true, "session_id": session}, err
}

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
		out, err = s.claim(q, w, session, id, now)
		return err
	})
	return
}

func (s *Store) claim(q req, w model.Object, session, id string, now float64) (*model.Assignment, error) {
	old, err := q.one("SELECT * FROM attempts WHERE claim_id=?", id)
	if err != nil {
		return nil, err
	}
	if old != nil {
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
	stop, err := paused(q)
	if err != nil {
		return nil, err
	}
	if stop || integer(w["draining"]) != 0 || now-number(w["last_seen"]) > s.lease {
		return nil, nil
	}
	mode := "COALESCE((" + q.field("scheduling") + "),'task')"
	exprCPU, exprMem := "CAST(("+q.field("cpu")+") AS DOUBLE PRECISION)", "CAST(("+q.field("memory_mb")+") AS DOUBLE PRECISION)"
	load, err := q.one("SELECT COUNT(*) AS n, COALESCE(SUM(CASE WHEN "+mode+"='task' THEN "+exprCPU+" ELSE 0 END),0) AS cpu, COALESCE(SUM(CASE WHEN "+mode+"='task' THEN "+exprMem+" ELSE 0 END),0) AS mem FROM attempts a JOIN tasks t ON t.id=a.task_id WHERE a.worker_session=? AND a.state IN ('RUNNING','STOPPING')", session)
	if err != nil || integer(load["n"]) >= integer(w["slots"]) {
		return nil, err
	}
	cpu, mem := number(w["cpu"]), number(w["memory_mb"])
	freeCPU, freeMem := cpu-number(load["cpu"]), mem-number(load["mem"])
	query := "SELECT * FROM tasks WHERE state='QUEUED' AND available_at<=? AND (" + q.field("pool") + ")=? AND (" + q.field("runtime_version") + ")=? AND " + exprCPU + "<=CASE WHEN " + mode + "='task' THEN CAST(? AS DOUBLE PRECISION) ELSE CAST(? AS DOUBLE PRECISION) END AND " + exprMem + "<=CASE WHEN " + mode + "='task' THEN CAST(? AS DOUBLE PRECISION) ELSE CAST(? AS DOUBLE PRECISION) END ORDER BY created_at,id LIMIT 1"
	task, err := q.one(query, now, w["pool"], w["runtime_version"], freeCPU, cpu, freeMem, mem)
	if err != nil || task == nil {
		return nil, err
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
	return &model.Assignment{Task: tid, Attempt: aid, Token: token, Number: ordinal, Spec: spec, Lease: lease}, nil
}

func valid(q req, i model.Identity, now float64) (model.Object, model.Object, error) {
	t, err := q.one("SELECT * FROM tasks WHERE id=?", i.Task)
	if err != nil {
		return nil, nil, err
	}
	a, err := q.one("SELECT * FROM attempts WHERE id=?", i.Attempt)
	if err != nil {
		return nil, nil, err
	}
	if t == nil || a == nil {
		return nil, nil, model.Missing("unknown task or attempt")
	}
	if t["current_attempt"] != i.Attempt || a["task_id"] != i.Task || a["worker_session"] != i.Session || a["token"] != i.Token || !active(t["state"]) || !active(a["state"]) || number(a["lease_until"]) <= now || number(a["deadline"]) <= now {
		return nil, nil, model.Conflict("execution lease is no longer valid")
	}
	return t, a, nil
}

type Lease struct {
	Cancel  bool    `json:"cancel"`
	Seconds float64 `json:"lease_seconds"`
}

func (s *Store) Renew(ctx context.Context, r model.Renewal) (out Lease, err error) {
	if err = model.CheckObject(r.Progress, 262144); err != nil {
		return
	}
	err = s.write(ctx, func(q req) error {
		now, err := q.now()
		if err != nil {
			return err
		}
		out, err = s.renew(q, r, now)
		return err
	})
	return
}
func (s *Store) renew(q req, r model.Renewal, now float64) (Lease, error) {
	task, a, err := valid(q, r.Identity, now)
	if err != nil {
		return Lease{}, err
	}
	until := min(now+s.lease, number(a["deadline"]))
	err = q.run("UPDATE attempts SET lease_until=?, progress=COALESCE(?,progress) WHERE id=?", until, nullable(r.Progress), r.Attempt)
	return Lease{task["state"] == "STOPPING", until - now}, err
}

func (s *Store) Complete(ctx context.Context, c model.Completion) (out model.Object, err error) {
	if !terminal(c.State) || len(c.Result)+len(c.Progress) > 1_000_000 {
		return nil, model.Invalid("invalid completion")
	}
	if err = model.CheckObject(c.Progress, 262144); err != nil {
		return nil, err
	}
	result := c.Result
	var normalized any
	if len(result) > 0 {
		if err = json.Unmarshal(result, &normalized); err != nil {
			return nil, model.Invalid("invalid completion result")
		}
	}
	hash, err := model.Fingerprint(model.Object{"state": c.State, "result": normalized, "error": c.Error, "retryable": c.Retryable})
	if err != nil {
		return nil, err
	}
	err = s.write(ctx, func(q req) error {
		old, err := q.one("SELECT * FROM attempts WHERE id=?", c.Attempt)
		if err != nil {
			return err
		}
		if old != nil && old["completion_hash"] != nil {
			if old["task_id"] != c.Task || old["worker_session"] != c.Session || old["token"] != c.Token || old["completion_hash"] != hash {
				return model.Conflict("conflicting completion")
			}
			out = model.Object{"accepted": true, "state": old["state"]}
			return nil
		}
		now, err := q.now()
		if err != nil {
			return err
		}
		t, _, err := valid(q, c.Identity, now)
		if err != nil {
			return err
		}
		state := c.State
		if t["state"] == "STOPPING" {
			state = "CANCELLED"
			result = nil
		} else if state == "CANCELLED" {
			return model.Conflict("task was not cancelled")
		}
		if err = q.run("UPDATE attempts SET state=?,finished_at=?,result=?,error=?,completion_hash=?,progress=COALESCE(?,progress) WHERE id=?", state, now, nullable(result), c.Error, hash, nullable(c.Progress), c.Attempt); err != nil {
			return err
		}
		if err = finish(q, t, state, nullable(result), c.Error, c.Retryable, now); err != nil {
			return err
		}
		if err = event(q, c.Task, c.Attempt, "completed", model.Object{"state": state, "error": c.Error}, now); err != nil {
			return err
		}
		out = model.Object{"accepted": true, "state": state}
		return nil
	})
	return
}

func finish(q req, t model.Object, state string, result, problem any, retry bool, now float64) error {
	spec, err := storedSpec(t)
	if err != nil {
		return err
	}
	count := integer(t["attempt_count"])
	delay := 0.0
	if state == "FAILED" && retry && count < spec.Attempts {
		state = "QUEUED"
		delay = min(spec.Retry*math.Pow(2, float64(count-1)), 3600)
	}
	if state != "SUCCEEDED" {
		result = nil
	}
	return q.run("UPDATE tasks SET state=?,available_at=?,updated_at=?,result=?,error=? WHERE id=?", state, now+delay, now, result, problem, t["id"])
}

const expired = " FROM attempts WHERE state IN ('RUNNING','STOPPING') AND (lease_until<=? OR deadline<=?)"

func (s *Store) Reap(ctx context.Context) error {
	q := s.read(ctx)
	now, err := q.now()
	if err != nil {
		return err
	}
	row, err := q.one("SELECT 1"+expired+" LIMIT 1", now, now)
	if err != nil || row == nil {
		return err
	}
	return s.write(ctx, func(q req) error {
		now, err := q.now()
		if err != nil {
			return err
		}
		rows, err := q.rows("SELECT *"+expired+" ORDER BY lease_until LIMIT 256", now, now)
		if err != nil {
			return err
		}
		for _, a := range rows {
			tid := text(a["task_id"])
			task, err := q.one("SELECT * FROM tasks WHERE id=?", tid)
			if err != nil {
				return err
			}
			if task["current_attempt"] != a["id"] {
				continue
			}
			attemptState, taskState, reason := "LOST", "FAILED", "lease expired"
			if task["state"] == "STOPPING" {
				attemptState, taskState = "CANCELLED", "CANCELLED"
			}
			if number(a["deadline"]) <= now {
				reason = "deadline exceeded"
			}
			if err = q.run("UPDATE attempts SET state=?,finished_at=?,error=? WHERE id=?", attemptState, now, reason, a["id"]); err != nil {
				return err
			}
			if err = finish(q, task, taskState, nil, reason, true, now); err != nil {
				return err
			}
			if err = event(q, tid, a["id"], "expired", model.Object{"reason": reason}, now); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) Cancel(ctx context.Context, id string) (out model.Object, err error) {
	err = s.write(ctx, func(q req) error {
		t, err := q.one("SELECT * FROM tasks WHERE id=?", id)
		if err != nil {
			return err
		}
		if t == nil {
			return model.Missing("unknown task")
		}
		if !terminal(t["state"]) && t["state"] != "STOPPING" {
			now, err := q.now()
			if err != nil {
				return err
			}
			state := "CANCELLED"
			if t["state"] != "QUEUED" {
				state = "STOPPING"
				if err = q.run("UPDATE attempts SET state='STOPPING' WHERE id=?", t["current_attempt"]); err != nil {
					return err
				}
			}
			if err = q.run("UPDATE tasks SET state=?,updated_at=? WHERE id=?", state, now, id); err != nil {
				return err
			}
			if err = event(q, id, t["current_attempt"], "cancel_requested", model.Object{}, now); err != nil {
				return err
			}
			t["state"], t["updated_at"] = state, now
		}
		out, err = publicTask(t)
		return err
	})
	return
}

func (s *Store) Retry(ctx context.Context, id, key string) (model.Object, error) {
	row, err := s.read(ctx).one("SELECT * FROM tasks WHERE id=?", id)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, model.Missing("unknown task")
	}
	if row["state"] != "FAILED" && row["state"] != "CANCELLED" {
		return nil, model.Conflict("only failed or cancelled tasks can be retried")
	}
	spec, err := storedSpec(row)
	if err != nil {
		return nil, err
	}
	return s.Submit(ctx, spec, "retry:"+id+":"+key, id)
}
