CREATE TABLE IF NOT EXISTS transaction_history (
    seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    op TEXT NOT NULL,
    task TEXT NOT NULL,
    at DOUBLE PRECISION NOT NULL,
    old_state JSONB,
    new_state JSONB,
    request JSONB
);

CREATE OR REPLACE FUNCTION sparegrid_job_state(job jobs) RETURNS JSONB
LANGUAGE SQL IMMUTABLE AS $$
    SELECT jsonb_build_object('state', job.state, 'worker', job.worker,
        'lease', job.lease, 'attempt', job.attempts, 'expires', job.expires)
$$;

CREATE OR REPLACE FUNCTION sparegrid_audit() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    at DOUBLE PRECISION := COALESCE(
        NULLIF(current_setting('sparegrid.decision_at', true), '')::double precision,
        EXTRACT(EPOCH FROM clock_timestamp())::double precision
    );
BEGIN
    IF TG_TABLE_NAME = 'jobs' THEN
        INSERT INTO transaction_history(op,task,at,old_state,new_state,request)
        VALUES (lower(TG_OP), COALESCE(NEW.id, OLD.id), at,
            CASE WHEN TG_OP <> 'INSERT' THEN sparegrid_job_state(OLD) END,
            CASE WHEN TG_OP <> 'DELETE' THEN sparegrid_job_state(NEW) END,
            NULLIF(current_setting('sparegrid.request', true), '')::jsonb);
    ELSIF TG_TABLE_NAME = 'revoked_workers' THEN
        INSERT INTO transaction_history(op,task,at) VALUES ('revoke',NEW.worker,NEW.revoked_at);
    ELSE
        INSERT INTO transaction_history(op,task,at,new_state)
        VALUES ('terminal',NEW.job,NEW.created,jsonb_build_object('state',NEW.kind,'worker',NEW.worker));
    END IF;
    RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS sparegrid_audit_jobs ON jobs;
CREATE TRIGGER sparegrid_audit_jobs AFTER INSERT OR UPDATE OR DELETE ON jobs
    FOR EACH ROW EXECUTE FUNCTION sparegrid_audit();
DROP TRIGGER IF EXISTS sparegrid_audit_revocations ON revoked_workers;
CREATE TRIGGER sparegrid_audit_revocations AFTER INSERT ON revoked_workers
    FOR EACH ROW EXECUTE FUNCTION sparegrid_audit();
DROP TRIGGER IF EXISTS sparegrid_audit_terminal ON task_events;
CREATE TRIGGER sparegrid_audit_terminal AFTER INSERT ON task_events
    FOR EACH ROW WHEN (NEW.kind IN ('complete','failed'))
    EXECUTE FUNCTION sparegrid_audit();
