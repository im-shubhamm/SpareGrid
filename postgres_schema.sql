CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    ordinal BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    kind TEXT NOT NULL,
    input TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('queued','running','complete','failed','cancelled')),
    worker TEXT,
    lease TEXT,
    expires DOUBLE PRECISION,
    renew_until DOUBLE PRECISION,
    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    result TEXT
);
CREATE INDEX jobs_running_worker ON jobs(worker, expires) WHERE state='running';
CREATE INDEX jobs_claimable ON jobs(kind, state, expires) WHERE state IN ('queued','running');
CREATE TABLE batches (id TEXT PRIMARY KEY, ordinal BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE);
CREATE TABLE batch_tasks (
    batch TEXT NOT NULL REFERENCES batches,
    position INTEGER NOT NULL,
    job TEXT NOT NULL UNIQUE REFERENCES jobs,
    label TEXT NOT NULL,
    PRIMARY KEY(batch, position)
);
CREATE TABLE batch_retries (original TEXT PRIMARY KEY REFERENCES batches, replacement TEXT NOT NULL UNIQUE REFERENCES batches);
CREATE TABLE pairing_codes (digest TEXT PRIMARY KEY, expires DOUBLE PRECISION NOT NULL);
CREATE TABLE compute_workers (
    id TEXT PRIMARY KEY,
    ordinal BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    name TEXT NOT NULL,
    digest TEXT NOT NULL UNIQUE
);
CREATE TABLE revoked_workers (worker TEXT PRIMARY KEY REFERENCES compute_workers, revoked_at DOUBLE PRECISION NOT NULL);
CREATE TABLE worker_presence (
    worker TEXT PRIMARY KEY REFERENCES compute_workers,
    last_seen DOUBLE PRECISION NOT NULL,
    availability TEXT NOT NULL,
    kinds TEXT NOT NULL
);
CREATE TABLE task_events (
    sequence BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job TEXT NOT NULL REFERENCES jobs,
    kind TEXT NOT NULL,
    worker TEXT NOT NULL,
    previous_worker TEXT,
    created DOUBLE PRECISION NOT NULL
);
CREATE INDEX task_events_job ON task_events(job, sequence);
CREATE UNIQUE INDEX one_terminal_event ON task_events(job) WHERE kind IN ('complete','failed','cancelled');
