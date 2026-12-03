CREATE TABLE IF NOT EXISTS schema_version (version INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS tasks (
 id TEXT PRIMARY KEY, request_key TEXT UNIQUE NOT NULL, request_hash TEXT NOT NULL,
 spec TEXT NOT NULL, state TEXT NOT NULL, attempt_count INTEGER NOT NULL,
 current_attempt TEXT, available_at DOUBLE PRECISION NOT NULL,
 created_at DOUBLE PRECISION NOT NULL, updated_at DOUBLE PRECISION NOT NULL,
 result TEXT, error TEXT
);
CREATE INDEX IF NOT EXISTS tasks_queue ON tasks(state, available_at, created_at);
CREATE TABLE IF NOT EXISTS workers (
 session_id TEXT PRIMARY KEY, name TEXT NOT NULL, pool TEXT NOT NULL,
 runtime_version TEXT NOT NULL, slots INTEGER NOT NULL, cpu INTEGER NOT NULL,
 memory_mb INTEGER NOT NULL, last_seen DOUBLE PRECISION NOT NULL,
 draining INTEGER NOT NULL, telemetry TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS attempts (
 id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id),
 number INTEGER NOT NULL, worker_session TEXT NOT NULL REFERENCES workers(session_id),
 token TEXT NOT NULL, claim_id TEXT UNIQUE NOT NULL, state TEXT NOT NULL,
 started_at DOUBLE PRECISION NOT NULL, finished_at DOUBLE PRECISION,
 lease_until DOUBLE PRECISION NOT NULL, deadline DOUBLE PRECISION NOT NULL,
 progress TEXT NOT NULL, result TEXT, error TEXT, completion_hash TEXT,
 UNIQUE(task_id, number)
);
CREATE INDEX IF NOT EXISTS attempts_worker ON attempts(worker_session, state);
CREATE INDEX IF NOT EXISTS attempts_lease ON attempts(state, lease_until);
CREATE INDEX IF NOT EXISTS attempts_deadline ON attempts(state, deadline);
CREATE TABLE IF NOT EXISTS events (
 id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id), attempt_id TEXT,
 kind TEXT NOT NULL, payload TEXT NOT NULL, created_at DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS events_task ON events(task_id, created_at);
CREATE TABLE IF NOT EXISTS control_settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS attempts_retention ON attempts(state, finished_at);
CREATE TABLE IF NOT EXISTS attempt_cleanup (
 attempt_id TEXT PRIMARY KEY REFERENCES attempts(id), cleaned_at DOUBLE PRECISION NOT NULL
);
