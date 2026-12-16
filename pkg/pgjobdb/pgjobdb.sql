SET LOCAL search_path = pg_catalog;
SET LOCAL check_function_bodies = false;
SET LOCAL standard_conforming_strings = on;

CREATE SCHEMA pgjobdb;

CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA pgjobdb;

COMMENT ON EXTENSION pgcrypto IS 'cryptographic functions';

CREATE OR REPLACE FUNCTION pgjobdb.crash_concern_threshold() RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE value INTEGER;
BEGIN
 SELECT crash_allowance INTO STRICT value FROM pgjobdb.resource_configuration WHERE singleton;
 IF value<=0 THEN RAISE EXCEPTION 'invalid crash default'; END IF;
 RETURN value;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb.scheduler_now() RETURNS timestamp with time zone
    LANGUAGE sql
    AS $$ SELECT clock_timestamp(); $$;

CREATE TABLE pgjobdb.jobs (
    goal_id text,
    dependency_wait_id text,
    tenant_id text NOT NULL,
    job_id text NOT NULL,
    alternate_after_seconds double precision,
    alternate_at timestamp with time zone,
    wait_for text[] DEFAULT '{}'::text[] NOT NULL,
    wait_until_is_deadline boolean DEFAULT false NOT NULL,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    available_at timestamp with time zone DEFAULT pgjobdb.scheduler_now() NOT NULL,
    expires_at timestamp with time zone DEFAULT 'infinity'::timestamp with time zone NOT NULL,
    lease_id text,
    lease_expires_at timestamp with time zone DEFAULT '-infinity'::timestamp with time zone NOT NULL,
    lease_expiration_count bigint DEFAULT 0 NOT NULL,
    consecutive_expirations bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT pgjobdb.scheduler_now() NOT NULL,
    cancel_requested boolean DEFAULT false NOT NULL,
    cancel_requested_by text,
    cancel_requested_at timestamp with time zone,
    route_job_type text,
    work_kind text,
    task_type text,
    resume_job_type text,
    task_input_ordinal bigint,
    task_output_ordinal bigint,
    task_input_hash text,
    alternate_job_type text,
    alternate_task_type text,
    lease_worker_id text,
    lease_route_job_type text,
    lease_work_kind text,
    lease_task_type text,
    crash_budget_remaining bigint DEFAULT pgjobdb.crash_concern_threshold() NOT NULL,
    resource_not_before_ns bigint,
    resource_not_before timestamp with time zone,
    resource_deadline timestamp with time zone,
    resource_resume json,
    last_lease_updated_at timestamp with time zone,
    CONSTRAINT jobs_alternate_after_seconds_nonnegative CHECK (((alternate_after_seconds IS NULL) OR ((alternate_after_seconds >= (0)::double precision) AND (alternate_after_seconds < 'Infinity'::double precision)))),
    CONSTRAINT jobs_crash_budget_remaining_check CHECK ((crash_budget_remaining >= 0)),
    CONSTRAINT jobs_lease_route_valid CHECK ((((lease_route_job_type IS NULL) AND (lease_work_kind IS NULL) AND (lease_task_type IS NULL)) OR ((lease_id IS NOT NULL) AND (lease_route_job_type IS NOT NULL) AND (lease_route_job_type <> ''::text) AND (lease_work_kind IS NOT NULL) AND ((lease_work_kind = 'JOB'::text) OR ((lease_work_kind = 'TASK'::text) AND (lease_task_type IS NOT NULL) AND (lease_task_type <> ''::text)))))),
    CONSTRAINT jobs_metadata_is_object CHECK ((jsonb_typeof(metadata) = 'object'::text)),
    CONSTRAINT jobs_metadata_size_limit CHECK ((pg_column_size(metadata) <= 8192)),
    CONSTRAINT jobs_native_route_valid CHECK ((((route_job_type IS NULL) AND (work_kind IS NULL) AND (task_type IS NULL) AND (resume_job_type IS NULL) AND (task_input_ordinal IS NULL) AND (task_output_ordinal IS NULL) AND (task_input_hash IS NULL)) OR ((route_job_type IS NOT NULL) AND (route_job_type <> ''::text) AND (work_kind IS NOT NULL) AND (((work_kind = 'JOB'::text) AND (task_type IS NULL) AND (resume_job_type IS NULL) AND (task_input_ordinal IS NULL) AND (task_output_ordinal IS NULL) AND (task_input_hash IS NULL)) OR ((work_kind = 'TASK'::text) AND (task_type IS NOT NULL) AND (task_type <> ''::text) AND (resume_job_type IS NOT NULL) AND (resume_job_type <> ''::text) AND (task_input_ordinal IS NOT NULL) AND (task_input_ordinal >= 0) AND (task_output_ordinal IS NOT NULL) AND (task_output_ordinal >= 0) AND (task_input_hash IS NOT NULL) AND (task_input_hash <> ''::text)))))),
    CONSTRAINT jobs_payload_is_object CHECK ((jsonb_typeof(payload) = 'object'::text)),
    CONSTRAINT jobs_payload_size_limit CHECK ((pg_column_size(payload) <= 512))
);

CREATE OR REPLACE FUNCTION pgjobdb.job_status_at(j pgjobdb.jobs, p_now timestamp with time zone) RETURNS text
    LANGUAGE sql STABLE
    AS $$
    SELECT CASE
            WHEN j.lease_expires_at > p_now THEN 'ACTIVE'
            WHEN j.cancel_requested THEN 'CANCELLED'
            WHEN j.resource_deadline IS NOT NULL AND j.resource_deadline<=p_now THEN 'READY'
            WHEN j.resource_not_before IS NOT NULL AND j.resource_not_before>p_now THEN 'AWAITING_FUTURE'
            WHEN EXISTS(SELECT 1 FROM pgjobdb.dependency_waits w WHERE w.tenant_id=j.tenant_id AND w.job_id=j.job_id
                AND w.wait_id=j.dependency_wait_id AND w.state='PENDING' AND (w.deadline IS NULL OR w.deadline>p_now)) THEN 'PENDING_JOBS'
            WHEN NOT j.wait_until_is_deadline AND j.available_at > p_now THEN 'AWAITING_FUTURE'
            WHEN EXISTS (
                SELECT 1
                FROM unnest(j.wait_for) AS dep_job_id
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM pgjobdb.jobs_archive ja
                    WHERE ja.tenant_id = j.tenant_id
                      AND ja.job_id = dep_job_id
                )
            ) AND NOT (j.wait_until_is_deadline AND j.available_at <= p_now) THEN 'PENDING_JOBS'
            WHEN j.crash_budget_remaining = 0 AND NOT (j.resource_deadline IS NOT NULL AND j.resource_deadline<=p_now) THEN 'CRASH_CONCERN'
            WHEN j.expires_at <= p_now THEN 'EXPIRED'
            ELSE 'READY'
        END;
$$;

CREATE TABLE pgjobdb.jobs_archive (
    goal_id text,
    archived_at timestamp with time zone DEFAULT pgjobdb.scheduler_now() NOT NULL,
    tenant_id text NOT NULL,
    job_id text NOT NULL,
    alternate_after_seconds double precision,
    alternate_at timestamp with time zone,
    wait_for text[] DEFAULT '{}'::text[] NOT NULL,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone DEFAULT 'infinity'::timestamp with time zone NOT NULL,
    lease_id text,
    lease_expiration_count bigint DEFAULT 0 NOT NULL,
    consecutive_expirations bigint DEFAULT 0 NOT NULL,
    cancel_requested boolean DEFAULT false NOT NULL,
    cancel_requested_by text,
    cancel_requested_at timestamp with time zone,
    completion_status text DEFAULT 'succeeded'::text NOT NULL,
    completion_detail text,
    completion_error_kind text,
    completion_retryable boolean,
    final_route_job_type text,
    final_work_kind text,
    final_task_type text,
    final_resume_job_type text,
    final_task_input_ordinal bigint,
    final_task_output_ordinal bigint,
    final_task_input_hash text,
    final_alternate_job_type text,
    final_alternate_task_type text,
    final_alternate_after_seconds double precision,
    final_alternate_at timestamp with time zone,
    final_wait_for text[],
    final_available_at timestamp with time zone,
    final_lease_expires_at timestamp with time zone,
    final_lease_worker_id text,
    final_cancel_requested boolean,
    crash_budget_remaining bigint DEFAULT 0 NOT NULL,
    resource_not_before_ns bigint,
    resource_not_before timestamp with time zone,
    resource_deadline timestamp with time zone,
    resource_resume json,
    last_lease_updated_at timestamp with time zone,
    CONSTRAINT jobs_archive_alternate_after_seconds_nonnegative CHECK (((alternate_after_seconds IS NULL) OR ((alternate_after_seconds >= (0)::double precision) AND (alternate_after_seconds < 'Infinity'::double precision)))),
    CONSTRAINT jobs_archive_crash_budget_remaining_check CHECK ((crash_budget_remaining >= 0)),
    CONSTRAINT jobs_archive_metadata_is_object CHECK ((jsonb_typeof(metadata) = 'object'::text)),
    CONSTRAINT jobs_archive_metadata_size_limit CHECK ((pg_column_size(metadata) <= 8192)),
    CONSTRAINT jobs_archive_native_snapshot_valid CHECK ((((final_route_job_type IS NULL) AND (final_work_kind IS NULL) AND (final_task_type IS NULL) AND (final_resume_job_type IS NULL) AND (final_task_input_ordinal IS NULL) AND (final_task_output_ordinal IS NULL) AND (final_task_input_hash IS NULL) AND (final_wait_for IS NULL) AND (final_available_at IS NULL) AND (final_cancel_requested IS NULL)) OR ((final_route_job_type IS NOT NULL) AND (final_route_job_type <> ''::text) AND (final_work_kind IS NOT NULL) AND (final_wait_for IS NOT NULL) AND (final_available_at IS NOT NULL) AND (final_cancel_requested IS NOT NULL) AND (((final_work_kind = 'JOB'::text) AND (final_task_type IS NULL) AND (final_resume_job_type IS NULL) AND (final_task_input_ordinal IS NULL) AND (final_task_output_ordinal IS NULL) AND (final_task_input_hash IS NULL)) OR ((final_work_kind = 'TASK'::text) AND (final_task_type IS NOT NULL) AND (final_task_type <> ''::text) AND (final_resume_job_type IS NOT NULL) AND (final_resume_job_type <> ''::text) AND (final_task_input_ordinal IS NOT NULL) AND (final_task_input_ordinal >= 0) AND (final_task_output_ordinal IS NOT NULL) AND (final_task_output_ordinal >= 0) AND (final_task_input_hash IS NOT NULL) AND (final_task_input_hash <> ''::text)))))),
    CONSTRAINT jobs_archive_payload_is_object CHECK ((jsonb_typeof(payload) = 'object'::text)),
    CONSTRAINT jobs_archive_payload_size_limit CHECK ((pg_column_size(payload) <= 512))
);

CREATE VIEW pgjobdb.jobs_with_status AS
 WITH status_calc AS (
         SELECT j.tenant_id,
            j.job_id,
            j.alternate_after_seconds,
            j.alternate_at,
            j.wait_for,
            j.payload,
            j.metadata,
            j.available_at,
            j.expires_at,
            j.lease_id,
            j.lease_expires_at,
            j.lease_expiration_count,
            j.consecutive_expirations,
            j.created_at,
            j.cancel_requested,
            j.cancel_requested_by,
            j.cancel_requested_at,
            j.route_job_type,
            j.work_kind,
            j.task_type,
            j.resume_job_type,
            j.task_input_ordinal,
            j.task_output_ordinal,
            j.task_input_hash,
            j.alternate_job_type,
            j.alternate_task_type,
            j.lease_worker_id,
            j.lease_route_job_type,
            j.lease_work_kind,
            j.lease_task_type,
            pgjobdb.job_status_at(j.*, pgjobdb.scheduler_now()) AS status,
            j.last_lease_updated_at
           FROM pgjobdb.jobs j
        ), ready_calc AS (
         SELECT sc.tenant_id,
            sc.job_id,
            sc.alternate_after_seconds,
            sc.alternate_at,
            sc.wait_for,
            sc.payload,
            sc.metadata,
            sc.available_at,
            sc.expires_at,
            sc.lease_id,
            sc.lease_expires_at,
            sc.lease_expiration_count,
            sc.consecutive_expirations,
            sc.created_at,
            sc.cancel_requested,
            sc.cancel_requested_by,
            sc.cancel_requested_at,
            sc.route_job_type,
            sc.work_kind,
            sc.task_type,
            sc.resume_job_type,
            sc.task_input_ordinal,
            sc.task_output_ordinal,
            sc.task_input_hash,
            sc.alternate_job_type,
            sc.alternate_task_type,
            sc.lease_worker_id,
            sc.lease_route_job_type,
            sc.lease_work_kind,
            sc.lease_task_type,
            sc.status,
                CASE
                    WHEN (sc.status = 'READY'::text) THEN GREATEST(sc.available_at, COALESCE(NULLIF(sc.lease_expires_at, '-infinity'::timestamp with time zone), sc.created_at),
                    CASE
                        WHEN (COALESCE(array_length(sc.wait_for, 1), 0) = 0) THEN sc.created_at
                        ELSE '-infinity'::timestamp with time zone
                    END)
                    ELSE NULL::timestamp with time zone
                END AS ready_since,
            sc.last_lease_updated_at
           FROM status_calc sc
        )
 SELECT tenant_id,
    job_id,
    alternate_after_seconds,
    alternate_at,
    wait_for,
    payload,
    metadata,
    available_at,
    expires_at,
    lease_id,
    lease_expires_at,
    lease_expiration_count,
    consecutive_expirations,
    created_at,
    cancel_requested,
    cancel_requested_by,
    cancel_requested_at,
    route_job_type,
    work_kind,
    task_type,
    resume_job_type,
    task_input_ordinal,
    task_output_ordinal,
    task_input_hash,
    alternate_job_type,
    alternate_task_type,
    lease_worker_id,
    lease_route_job_type,
    lease_work_kind,
    lease_task_type,
    status,
    ready_since,
    last_lease_updated_at
   FROM ready_calc rc;

CREATE OR REPLACE FUNCTION pgjobdb._archive_and_delete_job(p_locked_job pgjobdb.jobs_with_status, p_completion_status text, p_completion_detail text) RETURNS pgjobdb.jobs_archive
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_archive pgjobdb.jobs_archive%ROWTYPE;
BEGIN
    INSERT INTO pgjobdb.jobs_archive (
        tenant_id,
        job_id,
        alternate_after_seconds,
        alternate_at,
        wait_for,
        payload,
        metadata,
        created_at,
        expires_at,
        lease_id,
        last_lease_updated_at,
        lease_expiration_count,
        consecutive_expirations,
        cancel_requested,
        cancel_requested_by,
        cancel_requested_at,
        completion_status,
        completion_detail
    )
    VALUES (
        p_locked_job.tenant_id,
        p_locked_job.job_id,
        p_locked_job.alternate_after_seconds,
        p_locked_job.alternate_at,
        p_locked_job.wait_for,
        p_locked_job.payload,
        p_locked_job.metadata,
        p_locked_job.created_at,
        p_locked_job.expires_at,
        p_locked_job.lease_id,
        p_locked_job.last_lease_updated_at,
        p_locked_job.lease_expiration_count,
        p_locked_job.consecutive_expirations,
        p_locked_job.cancel_requested,
        p_locked_job.cancel_requested_by,
        p_locked_job.cancel_requested_at,
        p_completion_status,
        p_completion_detail
    )
    RETURNING * INTO v_archive;

    DELETE FROM pgjobdb.jobs
    WHERE tenant_id = p_locked_job.tenant_id
      AND job_id = p_locked_job.job_id;

    RETURN v_archive;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._archive_goal_identity() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE f pgjobdb.job_facts;
BEGIN
 SELECT * INTO STRICT f FROM pgjobdb.job_facts WHERE tenant_id=NEW.tenant_id AND job_id=NEW.job_id;
 IF NEW.goal_id IS NOT NULL AND NEW.goal_id<>f.goal_id THEN
  RAISE EXCEPTION 'archive goal differs from retained identity' USING ERRCODE='JGM01';
 END IF;
 NEW.goal_id:=f.goal_id;
 IF f.record_kind<>'EXECUTION' AND (
   NEW.completion_status IS DISTINCT FROM 'failed' OR NEW.created_at IS DISTINCT FROM f.created_at
   OR NEW.archived_at IS DISTINCT FROM f.goal_closed_at
   OR NEW.completion_detail IS DISTINCT FROM f.terminal_failure->>'message'
   OR NEW.lease_id IS NOT NULL OR NEW.final_route_job_type IS NOT NULL
   OR NEW.payload<>'{}'::jsonb OR NEW.metadata<>'{}'::jsonb
   OR NEW.wait_for<>'{}'::text[] OR NEW.cancel_requested
   OR NEW.final_lease_worker_id IS NOT NULL OR NEW.final_lease_expires_at IS NOT NULL
 ) THEN RAISE EXCEPTION 'protected archive differs from retained failure' USING ERRCODE='JGF01'; END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._archive_resource_state() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE active pgjobdb.jobs%ROWTYPE;
BEGIN
 SELECT * INTO active FROM pgjobdb.jobs WHERE tenant_id=NEW.tenant_id AND job_id=NEW.job_id;
 IF FOUND THEN
  NEW.crash_budget_remaining:=active.crash_budget_remaining;
  NEW.resource_not_before_ns:=active.resource_not_before_ns;
  NEW.resource_not_before:=active.resource_not_before;
  NEW.resource_deadline:=active.resource_deadline;
  NEW.resource_resume:=active.resource_resume;
 END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._cancel_job(p_tenant_id text, p_job_id text, p_worker_id text, p_reason text DEFAULT NULL::text) RETURNS pgjobdb.jobs
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_job pgjobdb.jobs%ROWTYPE;
    v_now TIMESTAMPTZ := pgjobdb.scheduler_now();
BEGIN
    PERFORM pgjobdb._goal_lock(p_tenant_id);
    IF p_tenant_id IS NULL THEN
        RAISE EXCEPTION 'tenant_id cannot be NULL';
    END IF;
    IF p_job_id IS NULL THEN
        RAISE EXCEPTION 'job_id cannot be NULL';
    END IF;
    IF p_worker_id IS NULL THEN
        RAISE EXCEPTION 'worker_id cannot be NULL';
    END IF;

    SELECT *
    INTO v_job
    FROM pgjobdb.jobs
    WHERE tenant_id = p_tenant_id
      AND job_id = p_job_id
    FOR UPDATE;

    IF NOT FOUND THEN
        IF EXISTS (SELECT 1 FROM pgjobdb.jobs_archive WHERE tenant_id = p_tenant_id AND job_id = p_job_id) THEN
            RAISE EXCEPTION 'job_id %/% has already completed and cannot be cancelled', p_tenant_id, p_job_id;
        END IF;
        RAISE EXCEPTION 'job_id %/% does not exist', p_tenant_id, p_job_id;
    END IF;

    IF v_job.cancel_requested THEN
        PERFORM pgjobdb._emit_trace_event(
            p_tenant_id,
            p_job_id,
            'job_cancel_requested',
            p_worker_id,
            jsonb_build_object(
                'tenant_id', p_tenant_id,
                'job_id', p_job_id,
                'worker_id', p_worker_id,
                'reason', p_reason,
                'already_cancelled', TRUE,
                'was_active', v_job.lease_expires_at > v_now
            )
        );
        RETURN v_job;
    END IF;

    UPDATE pgjobdb.jobs
    SET cancel_requested = TRUE,
        cancel_requested_by = p_worker_id,
        cancel_requested_at = v_now
    WHERE tenant_id = p_tenant_id
      AND job_id = p_job_id
    RETURNING * INTO v_job;

    PERFORM pgjobdb._emit_trace_event(
        p_tenant_id,
        p_job_id,
        'job_cancel_requested',
        p_worker_id,
        jsonb_build_object(
            'tenant_id', p_tenant_id,
            'job_id', p_job_id,
            'worker_id', p_worker_id,
            'reason', p_reason,
            'was_active', v_job.lease_expires_at > v_now
        )
    );

    RETURN v_job;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._cancel_waits(t text, j text, keep text DEFAULT NULL::text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE w RECORD;
BEGIN
 FOR w IN SELECT outcome FROM pgjobdb.dependency_waits WHERE tenant_id=t AND job_id=j AND state='PENDING' AND wait_id IS DISTINCT FROM keep LOOP
  PERFORM pgjobdb._save_wait(pgjobdb._close_wait(w.outcome,'CANCELLED'));
 END LOOP;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._canonical_client_json(p_value json, p_depth integer DEFAULT 0, p_normalize_numbers boolean DEFAULT true) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
    AS $$
DECLARE kind TEXT; result TEXT; item RECORD; s TEXT; coefficient TEXT; exponent NUMERIC:=0; negative BOOLEAN; pos INTEGER; n INTEGER;
BEGIN
 IF p_value IS NULL THEN RETURN 'absent'; END IF;
 IF octet_length(p_value::text)>65536 THEN RAISE EXCEPTION 'client payload exceeds size limit' USING ERRCODE='JCP03'; END IF;
 kind:=json_typeof(p_value);
 IF kind IN ('object','array') AND p_depth>=128 THEN RAISE EXCEPTION 'client payload nesting limit' USING ERRCODE='JCP01'; END IF;
 IF kind='object' THEN
  IF EXISTS(SELECT key FROM json_each(p_value) GROUP BY key HAVING count(*)>1) THEN RAISE EXCEPTION 'duplicate client payload object name' USING ERRCODE='JCP01'; END IF;
  result:='';
  FOR item IN SELECT key,value FROM json_each(p_value) ORDER BY key COLLATE "C" LOOP
   IF result<>'' THEN result:=result||','; END IF;
   result:=result||pgjobdb._client_json_string(item.key)||':'||pgjobdb._canonical_client_json(item.value,p_depth+1,p_normalize_numbers);
  END LOOP;
  RETURN '{'||result||'}';
 ELSIF kind='array' THEN
  result:='';
  FOR item IN SELECT value FROM json_array_elements(p_value) LOOP
   IF result<>'' THEN result:=result||','; END IF;
   result:=result||pgjobdb._canonical_client_json(item.value,p_depth+1,p_normalize_numbers);
  END LOOP;
  RETURN '['||result||']';
 ELSIF kind='string' THEN
  RETURN pgjobdb._client_json_string(p_value#>>'{}');
 ELSIF kind='number' THEN
  IF NOT p_normalize_numbers THEN RETURN btrim(p_value::text);END IF;
  s:=lower(btrim(p_value::text));negative:=left(s,1)='-';IF negative THEN s:=substr(s,2);END IF;
  pos:=strpos(s,'e');IF pos>0 THEN exponent:=substr(s,pos+1)::numeric;s:=substr(s,1,pos-1);END IF;
  pos:=strpos(s,'.');IF pos>0 THEN exponent:=exponent-(length(s)-pos);s:=replace(s,'.','');END IF;
  s:=ltrim(s,'0');IF s='' THEN RETURN '0';END IF;
  n:=length(s);s:=rtrim(s,'0');exponent:=exponent+n-length(s);
  RETURN CASE WHEN negative THEN '-' ELSE '' END||s||'e'||exponent::text;
 ELSE RETURN btrim(p_value::text);
 END IF;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._check_active_goal() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pgjobdb.job_facts f WHERE f.tenant_id=NEW.tenant_id AND f.job_id=NEW.job_id AND f.goal_id IS NOT DISTINCT FROM NEW.goal_id AND f.record_kind='EXECUTION') THEN
  RAISE EXCEPTION 'active goal differs from retained identity' USING ERRCODE='JGM01';
 END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._check_goal_cycle(t text, start_kind text, start_id text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE cyclic BOOLEAN;
BEGIN
 IF start_kind IS DISTINCT FROM 'job' THEN RAISE EXCEPTION 'legacy dependency target' USING ERRCODE='JGI01'; END IF;
 WITH RECURSIVE walk(kind,id,path,cycle) AS (
  SELECT start_kind,start_id,ARRAY[start_kind||':'||start_id],FALSE
  UNION ALL
  SELECT e.kind,e.id,w.path||(e.kind||':'||e.id),(e.kind||':'||e.id)=ANY(w.path)
  FROM walk w CROSS JOIN LATERAL (
   SELECT dt.target_kind AS kind,dt.target_id AS id FROM pgjobdb.dependency_targets dt
   JOIN pgjobdb.dependency_waits dw USING(tenant_id,job_id,wait_id)
   WHERE w.kind='job' AND dt.tenant_id=t AND dt.job_id=w.id
    AND (dw.deadline IS NULL OR dw.deadline>pgjobdb.scheduler_now())
    AND NOT EXISTS(SELECT 1 FROM pgjobdb.jobs_archive a WHERE a.tenant_id=t AND a.job_id=w.id)
  ) e WHERE NOT w.cycle
 ) SELECT EXISTS(SELECT 1 FROM walk WHERE cycle) INTO cyclic;
 IF cyclic THEN RAISE EXCEPTION 'dependency cycle' USING ERRCODE='JGC01'; END IF;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._client_json_string(p_text text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
 SELECT replace(replace(replace(replace(replace(to_json(p_text)::text,
 '<', E'\\u003c'), '>', E'\\u003e'), '&', E'\\u0026'), chr(8232), E'\\u2028'), chr(8233), E'\\u2029');
$$;

CREATE OR REPLACE FUNCTION pgjobdb._client_update_value(p_current json, p_mode text, p_value json) RETURNS json
    LANGUAGE plpgsql IMMUTABLE
    AS $$
DECLARE result JSON;
BEGIN
 IF p_mode IS NULL THEN
  IF p_value IS NOT NULL THEN RAISE EXCEPTION 'client update mode required' USING ERRCODE='JCP01';END IF;
  RETURN p_current;
 END IF;
 PERFORM pgjobdb._canonical_client_json(p_value);
 IF p_mode='reset' THEN result:=p_value;
 ELSIF p_mode='patch' AND p_value IS NOT NULL THEN
  result:=pgjobdb._canonical_client_json(pgjobdb._merge_client_json(p_current,p_value),0,FALSE)::JSON;
 ELSE RAISE EXCEPTION 'invalid client payload update' USING ERRCODE='JCP01';END IF;
 PERFORM pgjobdb._canonical_client_json(result);
 RETURN result;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._close_wait(p_outcome jsonb, p_state text) RETURNS jsonb
    LANGUAGE sql IMMUTABLE
    AS $$
 SELECT jsonb_set(jsonb_set(p_outcome,'{state}',to_jsonb(p_state)),'{dependencies}',
 COALESCE((SELECT jsonb_agg(CASE WHEN d->>'state'='PENDING' THEN (d-'blockedReason') || '{"state":"CANCELLED"}'::JSONB ELSE d END ORDER BY n)
 FROM jsonb_array_elements(p_outcome->'dependencies') WITH ORDINALITY x(d,n)), '[]'::JSONB));
$$;

CREATE OR REPLACE FUNCTION pgjobdb._complete_locked_job(p_locked_job pgjobdb.jobs_with_status, p_worker_id text, p_completion_status text, p_completion_detail text, p_trace_context jsonb DEFAULT '{}'::jsonb) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_archive pgjobdb.jobs_archive%ROWTYPE;
BEGIN
    p_locked_job.consecutive_expirations := 0;
    v_archive := pgjobdb._archive_and_delete_job(
        p_locked_job,
        COALESCE(p_completion_status, 'succeeded'),
        p_completion_detail
    );

    PERFORM pgjobdb._update_waiters_for_completion(p_locked_job.tenant_id, p_locked_job.job_id);

    PERFORM pgjobdb._emit_trace_event(
        p_locked_job.tenant_id,
        p_locked_job.job_id,
        'job_finished',
        p_worker_id,
        jsonb_build_object(
            'tenant_id', p_locked_job.tenant_id,
            'job_id', p_locked_job.job_id,
            'worker_id', p_worker_id
        ) || COALESCE(p_trace_context, '{}'::JSONB),
        jsonb_build_object('archived_row', to_jsonb(v_archive) - 'payload' - 'metadata')
    );

    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._complete_native_locked_job(p_locked_job pgjobdb.jobs_with_status, p_worker_id text, p_completion_status text, p_completion_detail text, p_error_kind text, p_retryable boolean) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_active pgjobdb.jobs%ROWTYPE;
BEGIN
    IF p_completion_status NOT IN
        ('success', 'failed_app', 'failed_system', 'failed_timeout', 'cancelled') THEN
        RAISE EXCEPTION 'invalid JobDB completion status';
    END IF;
    SELECT * INTO v_active FROM pgjobdb.jobs j
    WHERE j.tenant_id = p_locked_job.tenant_id AND j.job_id = p_locked_job.job_id
    FOR UPDATE;
    IF NOT FOUND OR v_active.route_job_type IS NULL THEN
        RAISE EXCEPTION 'native job state is missing';
    END IF;

    PERFORM pgjobdb._complete_locked_job(
        p_locked_job, p_worker_id, p_completion_status, p_completion_detail
    );
    UPDATE pgjobdb.jobs_archive a SET
        completion_error_kind = p_error_kind,
        completion_retryable = p_retryable,
        final_route_job_type = v_active.route_job_type,
        final_work_kind = v_active.work_kind,
        final_task_type = v_active.task_type,
        final_resume_job_type = v_active.resume_job_type,
        final_task_input_ordinal = v_active.task_input_ordinal,
        final_task_output_ordinal = v_active.task_output_ordinal,
        final_task_input_hash = v_active.task_input_hash,
        final_alternate_job_type = v_active.alternate_job_type,
        final_alternate_task_type = v_active.alternate_task_type,
        final_alternate_after_seconds = v_active.alternate_after_seconds,
        final_alternate_at = v_active.alternate_at,
        final_wait_for = v_active.wait_for,
        final_available_at = v_active.available_at,
        final_lease_expires_at = v_active.lease_expires_at,
        final_lease_worker_id = v_active.lease_worker_id,
        final_cancel_requested = v_active.cancel_requested
    WHERE a.tenant_id = v_active.tenant_id AND a.job_id = v_active.job_id;
    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._emit_trace_event(p_tenant_id text, p_job_id text, p_event_type text, p_worker_id text, p_input jsonb, p_output jsonb DEFAULT NULL::jsonb) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NOT pgjobdb.is_trace_enabled() THEN
        RETURN;
    END IF;

    INSERT INTO pgjobdb.jobs_trace (tenant_id, job_id, event_type, worker_id, input_data, output_data)
    VALUES (
        p_tenant_id,
        p_job_id,
        p_event_type,
        p_worker_id,
        COALESCE(p_input, '{}'::JSONB),
        p_output
    );
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._evaluate_wait(p_outcome jsonb, p_now timestamp with time zone) RETURNS jsonb
    LANGUAGE plpgsql STABLE
    AS $$
DECLARE w JSONB:=p_outcome; ds JSONB:=w->'dependencies'; d JSONB;
 v_tenant TEXT:=w#>>'{jobKey,tenantId}'; v_job TEXT; v_status TEXT; i INTEGER; pending BOOLEAN:=FALSE; failure JSONB;
BEGIN
 IF w->>'state'<>'PENDING' THEN RETURN w; END IF;
 IF (w->>'deadline')::TIMESTAMPTZ<=p_now THEN RETURN pgjobdb._close_wait(w,'TIMED_OUT'); END IF;
 FOR i IN 0..jsonb_array_length(ds)-1 LOOP
  d:=ds->i;
  IF d->>'state'<>'PENDING' THEN CONTINUE; END IF;
  IF d#>'{target,goalId}' IS NOT NULL THEN RAISE EXCEPTION 'legacy pending dependency' USING ERRCODE='JGI01'; END IF;
   v_job:=d#>>'{target,jobId}';
   IF NOT EXISTS(SELECT 1 FROM pgjobdb.job_facts WHERE tenant_id=v_tenant AND job_id=v_job) THEN RAISE EXCEPTION 'job not found' USING ERRCODE='JJN01'; END IF;
   SELECT completion_status INTO v_status FROM pgjobdb.jobs_archive WHERE tenant_id=v_tenant AND job_id=v_job;
   IF FOUND THEN
    IF v_status='success' OR d->>'condition'='complete' THEN d:=d || jsonb_build_object('state','SATISFIED','satisfiedByJobId',v_job);
    ELSE d:=d || jsonb_build_object('state','FAILED','failure',jsonb_build_object('code','job_dependency_failed','jobId',v_job,'message','prerequisite job '||v_job||' did not succeed'));
    END IF;
   END IF;
  ds:=jsonb_set(ds,ARRAY[i::TEXT],d);
  IF d->>'state'='FAILED' THEN
   RETURN pgjobdb._close_wait(w || jsonb_build_object('dependencies',ds,'failedDependencyIndex',i,'failure',d->'failure'),'FAILED');
  END IF;
  pending:=pending OR d->>'state'='PENDING';
 END LOOP;
 RETURN w || jsonb_build_object('dependencies',ds,'state',CASE WHEN pending THEN 'PENDING' ELSE 'SATISFIED' END);
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._exact_preparation_descriptor(descriptor text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
    AS $_$
DECLARE value jsonb; request jsonb; stamp text[]; fraction text; instant timestamp; offset_minutes integer;
BEGIN
 BEGIN value:=descriptor::jsonb; EXCEPTION WHEN invalid_text_representation THEN RETURN descriptor; END;
 IF jsonb_typeof(value->'Job') IS DISTINCT FROM 'object' OR value->>'Kind' NOT IN ('submit','restart') THEN RETURN descriptor; END IF;
 request:=value->'Job';
 IF request->'GoalID'='""'::jsonb THEN request:=request-'GoalID'; END IF;
 IF request->'ShareGoal'='false'::jsonb THEN request:=request-'ShareGoal'; END IF;
 IF request->'SupersedeGoal'='false'::jsonb THEN request:=request-'SupersedeGoal'; END IF;
 IF value->>'Kind'='submit' AND jsonb_typeof(request->'AvailableAt')='string' THEN
  stamp:=regexp_match(request->>'AvailableAt','^([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(\.[0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})$');
  IF stamp IS NOT NULL THEN
   BEGIN
    instant:=stamp[1]::timestamp;
    IF stamp[3]<>'Z' THEN
     offset_minutes:=substring(stamp[3] from 2 for 2)::integer*60+substring(stamp[3] from 5 for 2)::integer;
     IF left(stamp[3],1)='-' THEN offset_minutes:=-offset_minutes; END IF;
     instant:=instant-make_interval(mins=>offset_minutes);
    END IF;
    fraction:=rtrim(COALESCE(stamp[2],''),'0');
    IF fraction='.' THEN fraction:=''; END IF;
    IF extract(year from instant) BETWEEN 1 AND 9999 THEN
     request:=jsonb_set(request,'{AvailableAt}',to_jsonb(to_char(instant,'YYYY-MM-DD"T"HH24:MI:SS')||fraction||'Z'));
    END IF;
   EXCEPTION WHEN invalid_datetime_format OR datetime_field_overflow THEN NULL;
   END;
  END IF;
 END IF;
 RETURN jsonb_set(value,'{Job}',request)::text;
END $_$;

CREATE OR REPLACE FUNCTION pgjobdb._expire_goal_waits(tenants text[]) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE t TEXT; w RECORD;
BEGIN
 -- Lock only tenants with due waits, in stable order, before any job lock.
 FOR t IN SELECT DISTINCT tenant_id FROM pgjobdb.dependency_waits WHERE state='PENDING' AND deadline<=pgjobdb.scheduler_now()
  AND (tenants IS NULL OR tenant_id=ANY(tenants)) ORDER BY tenant_id LOOP
  PERFORM pgjobdb._goal_lock(t);
  FOR w IN SELECT outcome FROM pgjobdb.dependency_waits WHERE tenant_id=t AND state='PENDING' AND deadline<=pgjobdb.scheduler_now() LOOP
   PERFORM pgjobdb._save_wait(pgjobdb._evaluate_wait(w.outcome,pgjobdb.scheduler_now()));
  END LOOP;
 END LOOP;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._extend_lease(p_tenant_id text, p_job_id text, p_lease_id text, p_worker_id text, p_additional_seconds integer DEFAULT 60) RETURNS timestamp with time zone
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_job pgjobdb.jobs%ROWTYPE;
    v_new TIMESTAMPTZ;
    v_now TIMESTAMPTZ;
    v_updated pgjobdb.jobs%ROWTYPE;
BEGIN
    IF p_additional_seconds IS NULL OR p_additional_seconds <= 0 THEN
        RAISE EXCEPTION 'additional_seconds must be positive';
    END IF;

    -- Lock the base row, not the computed status view. Authority and expiry
    -- must be checked after any lock wait, immediately before the update.
    SELECT * INTO v_job FROM pgjobdb.jobs
    WHERE tenant_id = p_tenant_id AND job_id = p_job_id FOR UPDATE;
    IF NOT FOUND OR v_job.lease_id IS DISTINCT FROM p_lease_id THEN
        RAISE EXCEPTION 'native lease not found';
    END IF;
    IF v_job.lease_worker_id IS DISTINCT FROM p_worker_id THEN
        RAISE EXCEPTION 'native lease owner mismatch';
    END IF;
    IF v_job.lease_expires_at <= pgjobdb.scheduler_now() THEN
        RAISE EXCEPTION 'native lease not active';
    END IF;
    IF v_job.cancel_requested THEN
        RAISE EXCEPTION 'job %s/%s is cancelled and cannot extend the lease', p_tenant_id, p_job_id;
    END IF;

    v_now := pgjobdb.scheduler_now();
    v_new := v_now + make_interval(secs => p_additional_seconds);

    UPDATE pgjobdb.jobs
    SET lease_expires_at = v_new, last_lease_updated_at = v_now
    WHERE tenant_id = v_job.tenant_id
      AND job_id = v_job.job_id
      AND lease_id = v_job.lease_id RETURNING * INTO STRICT v_updated;
    PERFORM pgjobdb._record_lease_event(v_updated,v_now,NULL,NULL,v_job.lease_expires_at);

    PERFORM pgjobdb._emit_trace_event(
        p_tenant_id,
        p_job_id,
        'lease_extended',
        p_worker_id,
        jsonb_build_object(
            'tenant_id', p_tenant_id,
            'job_id', p_job_id,
            'lease_id', p_lease_id,
            'additional_seconds', p_additional_seconds
        ),
        jsonb_build_object(
            'previous_expires_at', v_job.lease_expires_at,
            'new_expires_at', v_new
        )
    );

    RETURN v_new;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._goal_lock(p_tenant text) RETURNS void
    LANGUAGE sql
    AS $$
 SELECT pg_advisory_xact_lock(hashtextextended('pgjobdb.goals:' || p_tenant, 0));
$$;

CREATE OR REPLACE FUNCTION pgjobdb._immutable_goal_id() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
 IF NEW.goal_id IS DISTINCT FROM OLD.goal_id THEN RAISE EXCEPTION 'primary goal is immutable' USING ERRCODE='JGF01'; END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._immutable_restart_source() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
 IF NEW.restart_source_job_id IS DISTINCT FROM OLD.restart_source_job_id THEN
  RAISE EXCEPTION 'restart source is immutable' USING ERRCODE='JGM01';
 END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._immutable_retained_goal() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
 IF (NEW.goal_origin,NEW.goal_created_at,NEW.record_kind,NEW.terminal_failure,NEW.cell_id,NEW.cell_repo)
  IS DISTINCT FROM (OLD.goal_origin,OLD.goal_created_at,OLD.record_kind,OLD.terminal_failure,OLD.cell_id,OLD.cell_repo)
  OR (OLD.goal_closed_at IS NOT NULL AND (NEW.goal_closed_at,NEW.goal_success_job_id,NEW.historical_goal_success)
   IS DISTINCT FROM (OLD.goal_closed_at,OLD.goal_success_job_id,OLD.historical_goal_success)) THEN
  RAISE EXCEPTION 'retained goal identity or first closure is immutable' USING ERRCODE='JGF01';
 END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._lock_job_for_status(p_tenant_id text, p_job_id text, p_status text, p_expected_lease_id text DEFAULT NULL::text, p_missing_message text DEFAULT NULL::text) RETURNS pgjobdb.jobs_with_status
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_row pgjobdb.jobs_with_status%ROWTYPE;
BEGIN
    IF p_tenant_id IS NULL THEN
        RAISE EXCEPTION 'tenant_id cannot be NULL';
    END IF;
    IF p_job_id IS NULL THEN
        RAISE EXCEPTION 'job_id cannot be NULL';
    END IF;

    SELECT *
    INTO v_row
    FROM pgjobdb.jobs_with_status
    WHERE tenant_id = p_tenant_id
      AND job_id = p_job_id
      AND (
          status = p_status
          OR (p_status = 'READY' AND status IN ('CRASH_CONCERN', 'EXPIRED'))
      )
      AND (p_expected_lease_id IS NULL OR lease_id = p_expected_lease_id)
    FOR UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION '%', COALESCE(p_missing_message, format('job %s/%s is not in a valid status (%s requested)', p_tenant_id, p_job_id, p_status));
    END IF;

    RETURN v_row;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._merge_client_json(p_target json, p_patch json) RETURNS json
    LANGUAGE plpgsql IMMUTABLE
    AS $$
DECLARE result TEXT:=''; item RECORD; merged_value JSON;
BEGIN
 IF json_typeof(p_patch) IS DISTINCT FROM 'object' THEN RETURN p_patch; END IF;
 IF json_typeof(p_target) IS DISTINCT FROM 'object' THEN p_target:='{}'::JSON; END IF;
 FOR item IN SELECT t.key,t.value FROM json_each(p_target) t WHERE NOT EXISTS(SELECT 1 FROM json_each(p_patch) p WHERE p.key=t.key) LOOP
  IF result<>'' THEN result:=result||',';END IF;
  result:=result||to_json(item.key)::text||':'||item.value::text;
 END LOOP;
 FOR item IN SELECT key,value FROM json_each(p_patch) LOOP
  IF json_typeof(item.value)='null' THEN CONTINUE;END IF;
  merged_value:=pgjobdb._merge_client_json(p_target->item.key,item.value);
  IF result<>'' THEN result:=result||',';END IF;
  result:=result||to_json(item.key)::text||':'||merged_value::text;
 END LOOP;
 RETURN ('{'||result||'}')::JSON;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._notify_work(p_tenant_id text, p_job_id text, p_job_type text, p_task_type text) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF pgjobdb.is_notify_enabled() THEN
        PERFORM pg_notify('pgjobdb.work', json_build_object(
            'tenantId', p_tenant_id, 'jobId', p_job_id,
            'route', json_build_object('jobType', p_job_type, 'taskType', COALESCE(p_task_type, ''))
        )::TEXT);
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._preparation_mismatch(old text, new text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
    AS $$
DECLARE a JSONB; b JSONB; f RECORD;
BEGIN
 BEGIN a:=old::JSONB; b:=new::JSONB; EXCEPTION WHEN invalid_text_representation THEN RETURN 'different job preparation'; END;
 IF a->'Data' IS DISTINCT FROM b->'Data' THEN RETURN 'different input'; END IF;
 FOR f IN SELECT * FROM (VALUES ('JobType','job type'),('Metadata','metadata'),('RunPolicy','run policy'),
 ('Prerequisites','prerequisites'),('Dependencies','dependencies'),('ShareGoal','goal sharing'),
 ('ClientPayloadUpdate','initial client payload'),('Schema','schema')) labels(key,label) LOOP
  IF a#>ARRAY['Job',f.key] IS DISTINCT FROM b#>ARRAY['Job',f.key] THEN RETURN 'different '||f.label; END IF;
 END LOOP;
 RETURN 'different job preparation';
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._record_lease_event(p_job pgjobdb.jobs, p_time timestamp with time zone, p_source text, p_previous_id text, p_previous_expiry timestamp with time zone) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE v_count INTEGER;
BEGIN
 INSERT INTO pgjobdb.lease_events(event_type,occurred_at,tenant_id,job_id,cell_id,cell_name,cell_repo,job_type,route_job_type,route_task_type,lease_id,worker_id,lease_expires_at,previous_lease_expires_at,acquisition_source,previous_lease_id)
 SELECT CASE WHEN p_source IS NULL THEN 'lease_renewed' ELSE 'lease_acquired' END,
 p_time,p_job.tenant_id,p_job.job_id,f.cell_id,c.name,c.repo,f.job_type,
 p_job.lease_route_job_type,p_job.lease_task_type,p_job.lease_id,p_job.lease_worker_id,
 p_job.lease_expires_at,p_previous_expiry,p_source,p_previous_id
 FROM pgjobdb.job_facts f JOIN pgjobdb.cells c ON c.tenant_id=f.tenant_id AND c.cell_id=f.cell_id
 WHERE f.tenant_id=p_job.tenant_id AND f.job_id=p_job.job_id;
 GET DIAGNOSTICS v_count=ROW_COUNT;
 IF v_count<>1 THEN RAISE EXCEPTION 'lease event: expected one snapshot, got %',v_count; END IF;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._register_wait(t text, j text, req jsonb, submission boolean DEFAULT false) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE old pgjobdb.dependency_waits%ROWTYPE; d JSONB; w JSONB; ds JSONB:='[]'; id TEXT:=req->>'waitId'; deadline TIMESTAMPTZ:=(req->>'deadline')::TIMESTAMPTZ;
BEGIN
 IF COALESCE(id,'')='' OR id ~ '[/\\?#% ]' OR (id='submission' AND NOT submission) THEN RAISE EXCEPTION 'invalid wait id' USING ERRCODE='JGI01'; END IF;
 PERFORM pgjobdb._validate_dependencies(req->'dependencies');
 IF jsonb_array_length(req->'dependencies')=0 THEN RAISE EXCEPTION 'empty dependency wait' USING ERRCODE='JGI01'; END IF;
 SELECT * INTO old FROM pgjobdb.dependency_waits WHERE tenant_id=t AND job_id=j AND wait_id=id;
 IF FOUND THEN
  IF old.descriptor IS DISTINCT FROM req->'dependencies' OR old.deadline IS DISTINCT FROM deadline THEN RAISE EXCEPTION 'wait descriptor changed' USING ERRCODE='JGW02'; END IF;
  PERFORM pgjobdb._save_wait(pgjobdb._evaluate_wait(old.outcome,pgjobdb.scheduler_now()));
  RETURN;
 END IF;
 FOR d IN SELECT value FROM jsonb_array_elements(req->'dependencies') LOOP
  IF d#>>'{target,jobId}'=j THEN RAISE EXCEPTION 'self dependency' USING ERRCODE='JGC01'; END IF;
  IF NOT EXISTS(SELECT 1 FROM pgjobdb.job_facts WHERE tenant_id=t AND job_id=d#>>'{target,jobId}') THEN RAISE EXCEPTION 'job not found' USING ERRCODE='JJN01'; END IF;
  ds:=ds||jsonb_build_array(d||'{"state":"PENDING"}'::JSONB);
 END LOOP;
 w:=jsonb_strip_nulls(jsonb_build_object('jobKey',jsonb_build_object('tenantId',t,'jobId',j),'waitId',id,'deadline',req->'deadline','state','PENDING','dependencies',ds));
 INSERT INTO pgjobdb.dependency_waits(tenant_id,job_id,wait_id,descriptor,deadline,state,outcome)
 VALUES(t,j,id,req->'dependencies',deadline,'PENDING',w);
 PERFORM pgjobdb._save_wait(pgjobdb._evaluate_wait(w,pgjobdb.scheduler_now()));
 PERFORM pgjobdb._check_goal_cycle(t,'job',j);
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._save_wait(p_outcome jsonb) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE t TEXT:=p_outcome#>>'{jobKey,tenantId}'; j TEXT:=p_outcome#>>'{jobKey,jobId}'; w TEXT:=p_outcome->>'waitId'; d JSONB;
BEGIN
 UPDATE pgjobdb.dependency_waits SET outcome=p_outcome,state=p_outcome->>'state' WHERE tenant_id=t AND job_id=j AND wait_id=w;
 DELETE FROM pgjobdb.dependency_targets WHERE tenant_id=t AND job_id=j AND wait_id=w;
 IF p_outcome->>'state'='PENDING' THEN
  FOR d IN SELECT value FROM jsonb_array_elements(p_outcome->'dependencies') LOOP
   IF d->>'state'='PENDING' THEN
    IF d#>'{target,goalId}' IS NOT NULL THEN RAISE EXCEPTION 'legacy pending dependency' USING ERRCODE='JGI01'; END IF;
    INSERT INTO pgjobdb.dependency_targets VALUES(t,j,w,'job',d#>>'{target,jobId}');
   END IF;
  END LOOP;
 ELSE
  -- NOTIFY is delivered only at commit; durable state remains authoritative.
  PERFORM pg_notify('pgjobdb_work',t);
 END IF;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._settle_target(t text, k text, id text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE w RECORD;
BEGIN
 IF k IS DISTINCT FROM 'job' THEN RAISE EXCEPTION 'legacy dependency target' USING ERRCODE='JGI01'; END IF;
 FOR w IN SELECT dw.outcome FROM pgjobdb.dependency_targets dt JOIN pgjobdb.dependency_waits dw USING(tenant_id,job_id,wait_id)
  WHERE dt.tenant_id=t AND dt.target_kind=k AND dt.target_id=id ORDER BY dw.job_id,dw.wait_id LOOP
  PERFORM pgjobdb._save_wait(pgjobdb._evaluate_wait(w.outcome,pgjobdb.scheduler_now()));
 END LOOP;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._terminal_goals() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
 PERFORM pgjobdb._cancel_waits(NEW.tenant_id,NEW.job_id);
 PERFORM pgjobdb._settle_target(NEW.tenant_id,'job',NEW.job_id);
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._update_client_payload(p_tenant text, p_job text, p_mode text, p_value json, p_expected bigint) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE state pgjobdb.job_client_state%ROWTYPE; value JSON;
BEGIN
 IF p_mode IS NULL THEN
  IF p_value IS NOT NULL OR p_expected IS NOT NULL THEN RAISE EXCEPTION 'invalid preserve update' USING ERRCODE='JCP01';END IF;
  RETURN;
 END IF;
 SELECT * INTO STRICT state FROM pgjobdb.job_client_state WHERE tenant_id=p_tenant AND job_id=p_job FOR UPDATE;
 IF p_expected IS NULL OR p_expected<0 THEN RAISE EXCEPTION 'expected revision required' USING ERRCODE='JCP01';END IF;
 IF state.revision<>p_expected OR state.revision=9223372036854775807 THEN RAISE EXCEPTION 'client payload revision conflict' USING ERRCODE='JCP02';END IF;
 value:=pgjobdb._client_update_value(state.client_payload,p_mode,p_value);
 UPDATE pgjobdb.job_client_state SET client_payload=value,revision=state.revision+1 WHERE tenant_id=p_tenant AND job_id=p_job;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._update_waiters_for_completion(p_tenant_id text, p_completed_job_id text) RETURNS TABLE(job_id text, route_job_type text, task_type text, became_unblocked boolean)
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF p_completed_job_id IS NULL THEN
        RETURN;
    END IF;

    RETURN QUERY
    SELECT *
    FROM pgjobdb._update_waiters_for_completion_bulk(p_tenant_id, ARRAY[p_completed_job_id]);
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._update_waiters_for_completion_bulk(p_tenant_id text, p_completed_jobs text[]) RETURNS TABLE(job_id text, route_job_type text, task_type text, became_unblocked boolean)
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_row RECORD;
    v_now TIMESTAMPTZ := pgjobdb.scheduler_now();
BEGIN
    IF p_completed_jobs IS NULL OR array_length(p_completed_jobs, 1) IS NULL OR array_length(p_completed_jobs, 1) = 0 THEN
        RETURN;
    END IF;

    FOR v_row IN
        WITH targets AS (
            SELECT j.*, ARRAY(
                SELECT pending.val
                FROM unnest(j.wait_for) WITH ORDINALITY AS pending(val, ord)
                WHERE pending.val IS NOT NULL
                  AND NOT (pending.val = ANY(p_completed_jobs))
                ORDER BY pending.ord
            ) AS remaining_wait_for
            FROM pgjobdb.jobs j
            WHERE j.tenant_id = p_tenant_id
              AND EXISTS (
                  SELECT 1
                  FROM unnest(j.wait_for) pending(job_id)
                  WHERE pending.job_id = ANY(p_completed_jobs)
              )
            FOR UPDATE
        ),
        updated AS (
            UPDATE pgjobdb.jobs j
            SET wait_for = t.remaining_wait_for,
                available_at = CASE WHEN j.wait_until_is_deadline
                    AND cardinality(t.remaining_wait_for) = 0 THEN v_now ELSE j.available_at END,
                wait_until_is_deadline = j.wait_until_is_deadline AND cardinality(t.remaining_wait_for) > 0
            FROM targets t
            WHERE j.tenant_id = t.tenant_id
              AND j.job_id = t.job_id
            RETURNING
                j.job_id,
                j.route_job_type, j.task_type,
                j.available_at,
                (COALESCE(array_length(j.wait_for, 1), 0) = 0) AS now_unblocked,
                j.cancel_requested,
                j.expires_at
        )
        SELECT *
        FROM updated
    LOOP
        IF v_row.now_unblocked
           AND v_row.available_at <= v_now
           AND NOT v_row.cancel_requested
           AND v_row.expires_at > v_now THEN
            PERFORM pgjobdb._notify_work(p_tenant_id, v_row.job_id, v_row.route_job_type, v_row.task_type);
        END IF;

        job_id := v_row.job_id;
        route_job_type := v_row.route_job_type;
        task_type := v_row.task_type;
        became_unblocked := v_row.now_unblocked;
        RETURN NEXT;
    END LOOP;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb._validate_dependencies(deps jsonb) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE d JSONB; target JSONB; seen JSONB:='[]';
BEGIN
 IF jsonb_typeof(deps) IS DISTINCT FROM 'array' THEN RAISE EXCEPTION 'invalid dependencies' USING ERRCODE='JGI01'; END IF;
 FOR d IN SELECT value FROM jsonb_array_elements(deps) LOOP
  target:=d->'target';
  IF jsonb_typeof(target->'jobId') IS DISTINCT FROM 'string' OR COALESCE(btrim(target->>'jobId'),'')=''
   OR target ? 'goalId' OR COALESCE(d->>'condition','') NOT IN ('success','complete')
   OR seen @> jsonb_build_array(target) THEN RAISE EXCEPTION 'invalid or duplicate dependency' USING ERRCODE='JGI01'; END IF;
  seen:=seen||jsonb_build_array(target);
 END LOOP;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb.archive_cancelled_jobs(p_worker_id text, p_tenant_ids text[] DEFAULT NULL::text[], p_limit integer DEFAULT 100) RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_archived_count INTEGER := 0;
    v_trace_enabled BOOLEAN := pgjobdb.is_trace_enabled();
    v_effective_limit INTEGER := COALESCE(p_limit, 0);
    v_tenant_id TEXT;
    v_job_ids TEXT[];
BEGIN
    FOR v_tenant_id IN SELECT DISTINCT tenant_id FROM pgjobdb.jobs WHERE cancel_requested
        AND (p_tenant_ids IS NULL OR cardinality(p_tenant_ids)=0 OR tenant_id=ANY(p_tenant_ids)) ORDER BY tenant_id LOOP
        PERFORM pgjobdb._goal_lock(v_tenant_id);
    END LOOP;
    IF p_worker_id IS NULL THEN
        RAISE EXCEPTION 'worker_id cannot be NULL';
    END IF;
    IF v_effective_limit <= 0 THEN
        RAISE EXCEPTION 'limit must be positive';
    END IF;

    WITH candidates AS (
        SELECT tenant_id, job_id
        FROM pgjobdb.jobs
        WHERE cancel_requested
          AND lease_expires_at <= pgjobdb.scheduler_now()
          AND (p_tenant_ids IS NULL OR array_length(p_tenant_ids, 1) IS NULL OR tenant_id = ANY(p_tenant_ids))
        ORDER BY created_at
        LIMIT v_effective_limit
        FOR UPDATE SKIP LOCKED
    ),
    archived AS (
        INSERT INTO pgjobdb.jobs_archive (
            tenant_id,
            job_id,
            alternate_after_seconds,
            alternate_at,
            wait_for,
            payload,
            metadata,
            created_at,
            expires_at,
            lease_id,
            last_lease_updated_at,
            lease_expiration_count,
            consecutive_expirations,
            cancel_requested,
            cancel_requested_by,
            cancel_requested_at,
            completion_status,
            completion_detail
        )
        SELECT
            j.tenant_id,
            j.job_id,
            j.alternate_after_seconds,
            j.alternate_at,
            j.wait_for,
            j.payload,
            j.metadata,
            j.created_at,
            j.expires_at,
            j.lease_id,
            j.last_lease_updated_at,
            j.lease_expiration_count,
            j.consecutive_expirations,
            j.cancel_requested,
            j.cancel_requested_by,
            j.cancel_requested_at,
            'cancelled',
            NULL
        FROM pgjobdb.jobs j
        INNER JOIN candidates c ON j.tenant_id = c.tenant_id AND j.job_id = c.job_id
        RETURNING *
    ),
    deleted AS (
        DELETE FROM pgjobdb.jobs j
        USING archived a
        WHERE j.tenant_id = a.tenant_id
          AND j.job_id = a.job_id
        RETURNING j.tenant_id, j.job_id
    ),
    per_job_trace AS (
        INSERT INTO pgjobdb.jobs_trace (tenant_id, job_id, event_type, worker_id, input_data, output_data)
        SELECT
            a.tenant_id,
            a.job_id,
            'job_cancel_archived',
            p_worker_id,
            jsonb_build_object(
                'tenant_id', a.tenant_id,
                'job_id', a.job_id,
                'worker_id', p_worker_id,
                'cancel_requested_at', a.cancel_requested_at
            ),
            jsonb_build_object('archived_row', to_jsonb(a) - 'payload' - 'metadata')
        FROM archived a
        WHERE v_trace_enabled
    ),
    tenant_groups AS (
        SELECT d.tenant_id, array_agg(d.job_id) AS job_ids
        FROM deleted d
        GROUP BY d.tenant_id
    )
    SELECT COUNT(*)
    INTO v_archived_count
    FROM deleted;

    IF v_archived_count = 0 THEN
        RETURN 0;
    END IF;

    -- Process each tenant's completed jobs to update waiters
    -- Use a recursive approach: iterate through recently archived cancelled jobs
    FOR v_tenant_id, v_job_ids IN
        WITH recent_archived AS (
            SELECT tenant_id, job_id
            FROM pgjobdb.jobs_archive
            WHERE cancel_requested
              AND NOT EXISTS (
                  SELECT 1 FROM pgjobdb.jobs j
                  WHERE j.tenant_id = jobs_archive.tenant_id
                    AND j.job_id = jobs_archive.job_id
              )
            ORDER BY created_at DESC
            LIMIT v_effective_limit
        )
        SELECT tenant_id, array_agg(job_id) AS job_ids
        FROM recent_archived
        GROUP BY tenant_id
    LOOP
        PERFORM pgjobdb._update_waiters_for_completion_bulk(v_tenant_id, v_job_ids);
    END LOOP;

    IF v_trace_enabled THEN
        PERFORM pgjobdb._emit_trace_event(
            'pgjobdb',
            'archive_cancelled_jobs',
            'job_cancel_archived_run',
            p_worker_id,
            jsonb_build_object(
                'worker_id', p_worker_id,
                'tenant_ids', p_tenant_ids,
                'limit', v_effective_limit,
                'archived_jobs', v_archived_count
            )
        );
    END IF;

    RETURN v_archived_count;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.cancel_native_job(p_tenant_id text, p_job_id text, p_worker_id text, p_reason text DEFAULT NULL::text) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE v_locked pgjobdb.jobs_with_status%ROWTYPE;
BEGIN
    PERFORM pgjobdb._goal_lock(p_tenant_id);
    IF NOT EXISTS (SELECT 1 FROM pgjobdb.jobs j
        WHERE j.tenant_id = p_tenant_id AND j.job_id = p_job_id
          AND j.route_job_type IS NOT NULL) THEN
        RAISE EXCEPTION 'native job not found';
    END IF;
    PERFORM pgjobdb._cancel_job(p_tenant_id, p_job_id, p_worker_id, p_reason);
    SELECT * INTO v_locked FROM pgjobdb.jobs_with_status WHERE tenant_id=p_tenant_id AND job_id=p_job_id;
    PERFORM pgjobdb._complete_native_locked_job(v_locked,p_worker_id,'cancelled',p_reason,NULL,FALSE);
    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.claim_append(p_tenant text, p_job text, p_lease text, p_worker text, p_seconds double precision) RETURNS timestamp with time zone
    LANGUAGE plpgsql
    AS $$
DECLARE old_id TEXT; updated pgjobdb.jobs%ROWTYPE; t TIMESTAMPTZ:=pgjobdb.scheduler_now();
BEGIN
 SELECT lease_id INTO old_id FROM pgjobdb.jobs WHERE tenant_id=p_tenant AND job_id=p_job FOR UPDATE;
 t:=pgjobdb.scheduler_now();
 UPDATE pgjobdb.jobs j SET lease_id=p_lease,lease_worker_id=p_worker,
 lease_expires_at=t+make_interval(secs=>p_seconds),
 last_lease_updated_at=t,
 lease_route_job_type=j.route_job_type,lease_work_kind=j.work_kind,lease_task_type=j.task_type,
 crash_budget_remaining=CASE WHEN j.lease_id IS NOT NULL AND left(j.lease_worker_id,13)<>'jobdb-append-' THEN greatest(j.crash_budget_remaining-1,0) ELSE j.crash_budget_remaining END
 WHERE j.tenant_id=p_tenant AND j.job_id=p_job AND NOT j.cancel_requested
 AND j.crash_budget_remaining>0
 AND (j.resource_not_before IS NULL OR j.resource_not_before<=t)
 AND (j.resource_deadline IS NULL OR j.resource_deadline>t)
 AND (j.lease_id IS NULL OR j.lease_expires_at<=t)
 RETURNING j.* INTO updated;
 IF NOT FOUND THEN RETURN NULL; END IF;
 PERFORM pgjobdb._record_lease_event(updated,t,'append',old_id,NULL);
 RETURN updated.lease_expires_at;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb.claim_native_task(p_tenant_id text, p_job_id text, p_worker_id text, p_job_type text, p_task_type text, p_resume_job_type text, p_input_ordinal bigint, p_output_ordinal bigint, p_input_hash text, p_lease_seconds integer) RETURNS TABLE(lease_id text, lease_expires_at timestamp with time zone)
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_job pgjobdb.jobs%ROWTYPE;
    v_now TIMESTAMPTZ;
    v_updated pgjobdb.jobs%ROWTYPE;
BEGIN
    PERFORM pgjobdb._expire_goal_waits(ARRAY[p_tenant_id]);
    v_now:=pgjobdb.scheduler_now();
    IF p_worker_id IS NULL OR p_worker_id = '' THEN
        RAISE EXCEPTION 'worker id is required';
    END IF;
    IF p_lease_seconds IS NULL OR p_lease_seconds < 1 OR p_lease_seconds > 86400 THEN
        RAISE EXCEPTION 'lease seconds must be between 1 and 86400';
    END IF;
    SELECT * INTO v_job FROM pgjobdb.jobs j
    WHERE j.tenant_id = p_tenant_id AND j.job_id = p_job_id FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native waiting task not found' USING ERRCODE = 'JTC01';
    END IF;
    -- Take the clock reading after any wait for the row lock.
    v_now := pgjobdb.scheduler_now();
    IF pgjobdb.job_status_at(v_job, v_now) <> 'READY' THEN
        RAISE EXCEPTION 'waiting task is not ready' USING ERRCODE = 'JTC01';
    END IF;
    IF (v_job.resource_not_before IS NOT NULL AND v_job.resource_not_before>v_now) OR v_job.crash_budget_remaining=0
        OR (v_job.resource_deadline IS NOT NULL AND v_job.resource_deadline<=v_now)
        OR v_job.cancel_requested OR v_job.lease_expires_at > v_now
        OR v_job.expires_at <= v_now THEN
        RAISE EXCEPTION 'waiting task is not eligible' USING ERRCODE = 'JTC01';
    END IF;
    IF v_job.work_kind IS DISTINCT FROM 'TASK'
        OR v_job.route_job_type IS DISTINCT FROM p_job_type
        OR v_job.task_type IS DISTINCT FROM p_task_type
        OR v_job.resume_job_type IS DISTINCT FROM p_resume_job_type
        OR v_job.task_input_ordinal IS DISTINCT FROM p_input_ordinal
        OR v_job.task_output_ordinal IS DISTINCT FROM p_output_ordinal
        OR v_job.task_input_hash IS DISTINCT FROM p_input_hash THEN
        RAISE EXCEPTION 'waiting task coordinates do not match' USING ERRCODE = 'JTC01';
    END IF;
    UPDATE pgjobdb.jobs j SET
        lease_id = gen_random_uuid()::TEXT,
        lease_worker_id = p_worker_id,
        lease_route_job_type = v_job.resume_job_type,
        lease_work_kind = 'JOB', lease_task_type = NULL,
        lease_expires_at = v_now + make_interval(secs => p_lease_seconds),
        last_lease_updated_at = v_now,
        lease_expiration_count = j.lease_expiration_count +
            CASE WHEN j.lease_id IS NOT NULL THEN 1 ELSE 0 END,
        crash_budget_remaining = CASE WHEN j.lease_id IS NOT NULL AND left(j.lease_worker_id,13)<>'jobdb-append-' THEN greatest(j.crash_budget_remaining-1,0) ELSE j.crash_budget_remaining END,
        work_kind = 'JOB',
        route_job_type = v_job.resume_job_type,
        task_type = NULL, resume_job_type = NULL,
        task_input_ordinal = NULL, task_output_ordinal = NULL, task_input_hash = NULL,
        alternate_job_type = NULL, alternate_task_type = NULL,
        alternate_after_seconds = NULL, alternate_at = NULL
    WHERE j.tenant_id = p_tenant_id AND j.job_id = p_job_id
    RETURNING j.* INTO STRICT v_updated;
    PERFORM pgjobdb._record_lease_event(v_updated,v_now,'task_completion',v_job.lease_id,NULL);
    RETURN QUERY SELECT v_updated.lease_id,v_updated.lease_expires_at;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.clear_crash_concern(p_tenant_id text, p_job_id text, p_worker_id text, p_reason text DEFAULT NULL::text) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_job pgjobdb.jobs%ROWTYPE;
    v_previous_consecutive BIGINT;
BEGIN
    IF p_tenant_id IS NULL THEN
        RAISE EXCEPTION 'tenant_id cannot be NULL';
    END IF;
    IF p_job_id IS NULL THEN
        RAISE EXCEPTION 'job_id cannot be NULL';
    END IF;
    IF p_worker_id IS NULL THEN
        RAISE EXCEPTION 'worker_id cannot be NULL';
    END IF;

    SELECT *
    INTO v_job
    FROM pgjobdb.jobs
    WHERE tenant_id = p_tenant_id
      AND job_id = p_job_id
    FOR UPDATE;

    IF NOT FOUND THEN
        IF EXISTS (SELECT 1 FROM pgjobdb.jobs_archive WHERE tenant_id = p_tenant_id AND job_id = p_job_id) THEN
            RAISE EXCEPTION 'job_id %/% has already been archived and cannot clear crash concern', p_tenant_id, p_job_id;
        END IF;
        RAISE EXCEPTION 'job_id %/% does not exist', p_tenant_id, p_job_id;
    END IF;

    IF v_job.cancel_requested THEN
        RAISE EXCEPTION 'job %/%  is cancelled and cannot clear crash concern', p_tenant_id, p_job_id;
    END IF;

    IF v_job.lease_expires_at>pgjobdb.scheduler_now() OR EXISTS(SELECT 1 FROM pgjobdb.job_facts WHERE tenant_id=p_tenant_id AND job_id=p_job_id AND hidden_at IS NOT NULL) THEN RAISE EXCEPTION 'cannot clear crash concern for live or hidden job'; END IF;
    v_previous_consecutive := v_job.consecutive_expirations;

    UPDATE pgjobdb.jobs
    SET consecutive_expirations = 0, crash_budget_remaining=pgjobdb.crash_concern_threshold()
    WHERE tenant_id = v_job.tenant_id
      AND job_id = v_job.job_id;

    PERFORM pgjobdb._emit_trace_event(
        p_tenant_id,
        p_job_id,
        'crash_concern_cleared',
        p_worker_id,
        jsonb_build_object(
            'tenant_id', p_tenant_id,
            'job_id', p_job_id,
            'worker_id', p_worker_id,
            'previous_consecutive_expirations', v_previous_consecutive,
            'reason', p_reason
        ),
        jsonb_build_object('consecutive_expirations', 0)
    );

    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.complete_native_job(p_tenant_id text, p_job_id text, p_lease_id text, p_worker_id text, p_completion_status text, p_completion_detail text, p_error_kind text, p_retryable boolean, p_client_mode text, p_client_value json, p_client_expected bigint) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_job pgjobdb.jobs_with_status%ROWTYPE;
BEGIN
    PERFORM pgjobdb._goal_lock(p_tenant_id);
    IF p_worker_id IS NULL OR p_worker_id = '' THEN
        RAISE EXCEPTION 'worker id is required';
    END IF;
    IF p_lease_id IS NULL OR p_lease_id = '' THEN
        RAISE EXCEPTION 'lease id is required';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pgjobdb.jobs j
        WHERE j.tenant_id = p_tenant_id AND j.job_id = p_job_id
          AND j.lease_id = p_lease_id AND j.lease_worker_id = p_worker_id) THEN
        RAISE EXCEPTION 'native lease owner mismatch';
    END IF;
    v_job := pgjobdb._lock_job_for_status(
        p_tenant_id, p_job_id, 'ACTIVE', p_lease_id,
        format('native lease not active for job %s/%s', p_tenant_id, p_job_id)
    );
    IF v_job.lease_expires_at<=pgjobdb.scheduler_now() OR v_job.cancel_requested THEN RAISE EXCEPTION 'native lease not active';END IF;
    PERFORM pgjobdb._update_client_payload(p_tenant_id,p_job_id,p_client_mode,p_client_value,p_client_expected);
    RETURN pgjobdb._complete_native_locked_job(
        v_job, p_worker_id, p_completion_status,
        p_completion_detail, p_error_kind, p_retryable
    );
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.complete_native_unheld_job(p_tenant_id text, p_job_id text, p_worker_id text, p_completion_status text, p_completion_detail text DEFAULT NULL::text, p_error_kind text DEFAULT NULL::text, p_retryable boolean DEFAULT NULL::boolean) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_job pgjobdb.jobs_with_status%ROWTYPE;
BEGIN
    PERFORM pgjobdb._goal_lock(p_tenant_id);
    IF p_worker_id IS NULL OR p_worker_id = '' THEN
        RAISE EXCEPTION 'worker id is required';
    END IF;
    v_job := pgjobdb._lock_job_for_status(
        p_tenant_id, p_job_id, 'READY', NULL,
        format('native job %s/%s is not unheld', p_tenant_id, p_job_id)
    );
    RETURN pgjobdb._complete_native_locked_job(
        v_job, p_worker_id, p_completion_status,
        p_completion_detail, p_error_kind, p_retryable
    );
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.delete_native_jobs(p_tenant_id text, p_job_ids text[], p_created_before timestamp with time zone, p_metadata_predicates jsonb, p_all boolean, p_dry_run boolean, p_now timestamp with time zone) RETURNS TABLE(matched_count bigint, deleted_count bigint)
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_id TEXT;
    v_job pgjobdb.jobs%ROWTYPE;
    v_count BIGINT := 0;
BEGIN
    PERFORM pgjobdb._goal_lock(p_tenant_id);
    IF p_tenant_id IS NULL OR btrim(p_tenant_id) = '' OR p_now IS NULL
        OR p_all IS NULL OR p_dry_run IS NULL
        OR jsonb_typeof(p_metadata_predicates) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'invalid deletion request';
    END IF;
    IF p_all = (COALESCE(cardinality(p_job_ids),0) > 0 OR p_created_before IS NOT NULL
        OR jsonb_array_length(p_metadata_predicates) > 0) THEN
        RAISE EXCEPTION 'choose deletion selectors or all, exclusively';
    END IF;
    IF p_dry_run THEN
        RETURN QUERY SELECT count(*),0::BIGINT FROM pgjobdb.job_facts f
        WHERE f.tenant_id=p_tenant_id AND f.hidden_at IS NULL
          AND (COALESCE(cardinality(p_job_ids),0)=0 OR f.job_id=ANY(p_job_ids))
          AND (p_created_before IS NULL OR f.created_at<p_created_before)
          AND NOT EXISTS (
              SELECT 1 FROM jsonb_array_elements(p_metadata_predicates) predicate(item)
              WHERE NOT EXISTS (SELECT 1 FROM jsonb_array_elements(predicate.item->'values') value(item)
                  WHERE f.app_metadata #> ARRAY(SELECT jsonb_array_elements_text(predicate.item->'path')) = value.item)
          );
        RETURN;
    END IF;

    -- Identity locks serialize repeated deletion and parent-authorized creation.
    -- Active-row locks serialize acquisition and all lease mutations. A row that
    -- completed while we waited is already archived and retains that outcome.
    FOR v_id IN SELECT f.job_id FROM pgjobdb.job_facts f
        WHERE f.tenant_id=p_tenant_id AND f.hidden_at IS NULL
          AND (COALESCE(cardinality(p_job_ids),0)=0 OR f.job_id=ANY(p_job_ids))
          AND (p_created_before IS NULL OR f.created_at<p_created_before)
          AND NOT EXISTS (
              SELECT 1 FROM jsonb_array_elements(p_metadata_predicates) predicate(item)
              WHERE NOT EXISTS (SELECT 1 FROM jsonb_array_elements(predicate.item->'values') value(item)
                  WHERE f.app_metadata #> ARRAY(SELECT jsonb_array_elements_text(predicate.item->'path')) = value.item)
          )
        ORDER BY f.job_id FOR UPDATE OF f
    LOOP
        SELECT * INTO v_job FROM pgjobdb.jobs
        WHERE tenant_id=p_tenant_id AND job_id=v_id FOR UPDATE;
        IF FOUND THEN
            INSERT INTO pgjobdb.jobs_archive (
                archived_at,tenant_id,job_id,alternate_after_seconds,alternate_at,wait_for,
                payload,metadata,created_at,expires_at,lease_id,lease_expiration_count,consecutive_expirations,
                cancel_requested,cancel_requested_by,cancel_requested_at,completion_status,completion_detail,
                completion_error_kind,completion_retryable,
                final_route_job_type,final_work_kind,final_task_type,final_resume_job_type,
                final_task_input_ordinal,final_task_output_ordinal,final_task_input_hash,
                final_alternate_job_type,final_alternate_task_type,final_alternate_after_seconds,final_alternate_at,
                final_wait_for,final_available_at,final_lease_expires_at,final_lease_worker_id,final_cancel_requested,last_lease_updated_at
            ) VALUES (
                p_now,v_job.tenant_id,v_job.job_id,v_job.alternate_after_seconds,v_job.alternate_at,v_job.wait_for,
                v_job.payload,v_job.metadata,v_job.created_at,v_job.expires_at,NULL,v_job.lease_expiration_count,0,
                TRUE,'job-deletion',p_now,'cancelled','job deleted',NULL,FALSE,
                v_job.route_job_type,v_job.work_kind,v_job.task_type,v_job.resume_job_type,
                v_job.task_input_ordinal,v_job.task_output_ordinal,v_job.task_input_hash,
                v_job.alternate_job_type,v_job.alternate_task_type,v_job.alternate_after_seconds,v_job.alternate_at,
                v_job.wait_for,v_job.available_at,'-infinity',NULL,TRUE,v_job.last_lease_updated_at
            );
            DELETE FROM pgjobdb.jobs WHERE tenant_id=p_tenant_id AND job_id=v_id;
            PERFORM pgjobdb._update_waiters_for_completion(p_tenant_id,v_id);
        END IF;
        UPDATE pgjobdb.job_facts SET hidden_at=p_now WHERE tenant_id=p_tenant_id AND job_id=v_id;
        IF pgjobdb.is_trace_enabled() THEN
            INSERT INTO pgjobdb.jobs_trace (tenant_id,job_id,event_type,worker_id,event_at,input_data,output_data)
            VALUES(p_tenant_id,v_id,'job_deleted','job-deletion',p_now,'{}'::JSONB,'{}'::JSONB);
        END IF;
        v_count:=v_count+1;
    END LOOP;
    RETURN QUERY SELECT v_count,v_count;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.dependency_wait_info(t text, j text, id text) RETURNS jsonb
    LANGUAGE plpgsql STABLE
    AS $$
DECLARE w JSONB;
BEGIN
 SELECT outcome INTO w FROM pgjobdb.dependency_waits WHERE tenant_id=t AND job_id=j AND wait_id=id;
 IF NOT FOUND THEN RAISE EXCEPTION 'wait not found' USING ERRCODE='JGW01'; END IF;
 RETURN pgjobdb._evaluate_wait(w,statement_timestamp());
END $$;

CREATE OR REPLACE FUNCTION pgjobdb.effective_native_route(j pgjobdb.jobs, p_now timestamp with time zone) RETURNS TABLE(effective_job_type text, effective_work_kind text, effective_task_type text, alternate_due boolean)
    LANGUAGE sql STABLE
    AS $$
    SELECT CASE WHEN deadline_due THEN COALESCE(j.resource_resume#>>'{route,jobType}',j.route_job_type) WHEN due THEN j.alternate_job_type ELSE j.route_job_type END,
        CASE WHEN deadline_due THEN 'JOB' WHEN due THEN CASE WHEN j.alternate_task_type IS NULL THEN 'JOB' ELSE 'TASK' END ELSE j.work_kind END,
        CASE WHEN deadline_due THEN NULL WHEN due THEN j.alternate_task_type ELSE j.task_type END, due AND NOT deadline_due
    FROM (SELECT COALESCE(j.resource_deadline<=p_now,FALSE) AS deadline_due, COALESCE(j.alternate_job_type IS NOT NULL AND j.alternate_at IS NOT NULL
        AND p_now >= j.alternate_at, FALSE) AS due) alt;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.get_native_job(p_tenant_id text, p_job_id text) RETURNS TABLE(job_details jsonb, client_payload json, client_payload_revision bigint, initial_payload_digest text)
    LANGUAGE sql STABLE
    SET TimeZone = 'UTC'
    AS $$
    SELECT to_jsonb(n),c.client_payload,c.revision,c.initial_payload_digest FROM pgjobdb.native_jobs n LEFT JOIN pgjobdb.job_client_state c USING(tenant_id,job_id)
    WHERE n.tenant_id = p_tenant_id AND n.job_id = p_job_id;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.get_native_job_status(p_tenant_id text, p_job_id text) RETURNS SETOF jsonb
    LANGUAGE sql STABLE
    SET TimeZone = 'UTC'
    AS $$
    SELECT jsonb_build_object(
        'tenant_id', n.tenant_id, 'job_id', n.job_id,
        'store', n.store, 'status', n.status,
        'job_type', n.job_type, 'created_at', n.created_at,
        'archived_at', n.archived_at,
        'completion_status', n.completion_status,
        'completion_detail', n.completion_detail,
        'cancel_requested', n.cancel_requested
    ) FROM pgjobdb.native_jobs n
    WHERE n.tenant_id = p_tenant_id AND n.job_id = p_job_id;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.get_native_work(p_worker_id text, p_tenant_ids text[], p_job_types text[], p_task_selectors jsonb, p_app_metadata_contains jsonb, p_lease_seconds integer, p_target_tenant_id text, p_target_job_id text, p_metadata_predicates jsonb, p_cell_ids text[]) RETURNS TABLE(tenant_id text, job_id text, lease_id text, lease_expires_at timestamp with time zone, job_type text, route_job_type text, work_kind text, task_type text, resume_job_type text, task_input_ordinal bigint, task_output_ordinal bigint, task_input_hash text, run_policy jsonb, client_payload json, client_payload_revision bigint, schema_hash text, goal_id text, cell jsonb, crash_budget_remaining bigint, resource_resume json)
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_now TIMESTAMPTZ := pgjobdb.scheduler_now();
    v_updated pgjobdb.jobs%ROWTYPE;
    v_previous TEXT;
    v_result RECORD;
BEGIN
    IF p_worker_id IS NULL OR p_worker_id = '' THEN
        RAISE EXCEPTION 'worker id is required';
    END IF;
    IF p_lease_seconds IS NULL OR p_lease_seconds < 1 OR p_lease_seconds > 86400 THEN
        RAISE EXCEPTION 'lease seconds must be between 1 and 86400';
    END IF;
    IF jsonb_typeof(p_task_selectors) IS DISTINCT FROM 'array'
        OR jsonb_typeof(p_app_metadata_contains) IS DISTINCT FROM 'object'
        OR jsonb_typeof(p_metadata_predicates) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'task selectors and metadata predicates must be arrays; metadata containment must be an object';
    END IF;
    IF (p_target_tenant_id IS NULL) <> (p_target_job_id IS NULL) THEN
        RAISE EXCEPTION 'target tenant and job id must be provided together';
    END IF;

    PERFORM pgjobdb._goal_lock(t) FROM (SELECT DISTINCT unnest(p_tenant_ids) AS t ORDER BY t) tenants;
    PERFORM pgjobdb._expire_goal_waits(p_tenant_ids);
    v_now:=pgjobdb.scheduler_now();
    WITH candidate AS (
        SELECT j.tenant_id, j.job_id, j.lease_id AS previous_id,
            route.effective_job_type,
            route.effective_work_kind,
            route.effective_task_type, route.alternate_due
        FROM pgjobdb.jobs j
        -- Readiness and route selection share one database-clock observation,
        -- so crossing a deadline mid-statement cannot select a body route.
        -- Lock the base row below to preserve SKIP LOCKED acquisition.
        JOIN pgjobdb.job_facts f USING (tenant_id, job_id) LEFT JOIN pgjobdb.job_client_state c USING (tenant_id,job_id)
        CROSS JOIN LATERAL pgjobdb.effective_native_route(j, v_now) route
        WHERE pgjobdb.job_status_at(j, v_now) = 'READY'
          AND f.cell_id=ANY(p_cell_ids)
          AND EXISTS(SELECT 1 FROM pgjobdb.cells c WHERE c.tenant_id=f.tenant_id AND c.cell_id=f.cell_id AND c.state='ACTIVE')
          AND j.route_job_type IS NOT NULL
          AND (p_tenant_ids IS NULL OR j.tenant_id = ANY(p_tenant_ids))
          AND (p_target_tenant_id IS NULL
            OR (j.tenant_id = p_target_tenant_id AND j.job_id = p_target_job_id))
          AND j.cancel_requested = FALSE
          AND j.expires_at > v_now
          AND j.lease_expires_at <= v_now
          AND f.app_metadata @> p_app_metadata_contains
          AND NOT EXISTS (
              SELECT 1 FROM jsonb_array_elements(p_metadata_predicates) AS predicate(item)
              WHERE NOT EXISTS (
                  SELECT 1 FROM jsonb_array_elements(predicate.item->'values') AS value(item)
                  WHERE f.app_metadata #> ARRAY(
                      SELECT jsonb_array_elements_text(predicate.item->'path')
                  ) = value.item
              )
          )
          AND (
              (route.effective_work_kind = 'JOB'
                  AND route.effective_job_type = ANY(COALESCE(p_job_types, ARRAY[]::TEXT[])))
              OR (route.effective_work_kind = 'TASK' AND EXISTS (
                  SELECT 1 FROM jsonb_array_elements(p_task_selectors) AS selector(item)
                  WHERE selector.item->>'job_type' = route.effective_job_type
                    AND selector.item->>'task_type' = route.effective_task_type
              ))
          )
        ORDER BY j.available_at, j.created_at, j.tenant_id, j.job_id
        FOR UPDATE OF j SKIP LOCKED
        LIMIT 1
    ), stamped AS MATERIALIZED (
        SELECT c.*, pgjobdb.scheduler_now() AS lease_updated_at FROM candidate c
    ), leased AS (
        UPDATE pgjobdb.jobs j SET
            lease_id = gen_random_uuid()::TEXT,
            lease_worker_id = p_worker_id,
            lease_route_job_type = c.effective_job_type,
            lease_work_kind = c.effective_work_kind,
            lease_task_type = c.effective_task_type,
            -- Promote only the matched, locked candidate. Primary claims leave
            -- the alternate and its original eligibility timestamp intact.
            route_job_type = c.effective_job_type,
            work_kind = c.effective_work_kind,
            task_type = c.effective_task_type,
            resume_job_type = CASE WHEN c.effective_work_kind = 'TASK' THEN j.resume_job_type END,
            task_input_ordinal = CASE WHEN c.effective_work_kind = 'TASK' THEN j.task_input_ordinal END,
            task_output_ordinal = CASE WHEN c.effective_work_kind = 'TASK' THEN j.task_output_ordinal END,
            task_input_hash = CASE WHEN c.effective_work_kind = 'TASK' THEN j.task_input_hash END,
            alternate_job_type = CASE WHEN NOT c.alternate_due THEN j.alternate_job_type END,
            alternate_task_type = CASE WHEN NOT c.alternate_due THEN j.alternate_task_type END,
            alternate_after_seconds = CASE WHEN NOT c.alternate_due THEN j.alternate_after_seconds END,
            alternate_at = CASE WHEN NOT c.alternate_due THEN j.alternate_at END,
            lease_expires_at = c.lease_updated_at + make_interval(secs => p_lease_seconds),
            last_lease_updated_at = c.lease_updated_at,
            lease_expiration_count = j.lease_expiration_count +
                CASE WHEN j.lease_id IS NOT NULL THEN 1 ELSE 0 END,
            crash_budget_remaining = CASE WHEN j.lease_id IS NOT NULL AND left(j.lease_worker_id,13)<>'jobdb-append-' THEN greatest(j.crash_budget_remaining-1,0) ELSE j.crash_budget_remaining END
        FROM stamped c
        WHERE j.tenant_id = c.tenant_id AND j.job_id = c.job_id
        RETURNING j AS updated, c.previous_id
    )
    SELECT l.updated, l.previous_id INTO v_result FROM leased l;
    IF NOT FOUND THEN RETURN; END IF;
    v_updated:=v_result.updated; v_previous:=v_result.previous_id;
    PERFORM pgjobdb._record_lease_event(v_updated,v_updated.last_lease_updated_at,
      CASE WHEN p_target_job_id IS NULL THEN 'poll' ELSE 'targeted' END,v_previous,NULL);
    RETURN QUERY
    SELECT l.tenant_id, l.job_id, l.lease_id, l.lease_expires_at,
        f.job_type, l.lease_route_job_type, l.lease_work_kind, l.lease_task_type,
        l.resume_job_type, l.task_input_ordinal, l.task_output_ordinal,
        l.task_input_hash, f.run_policy, c.client_payload, c.revision, f.schema_hash, l.goal_id, jsonb_build_object('cell',f.cell_name,'cellId',f.cell_id,'cellRepo',f.cell_repo), l.crash_budget_remaining, l.resource_resume
    FROM (SELECT (v_updated).*) l JOIN pgjobdb.job_facts f USING (tenant_id,job_id) LEFT JOIN pgjobdb.job_client_state c USING(tenant_id,job_id);
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.is_notify_enabled() RETURNS boolean
    LANGUAGE sql
    AS $$
    SELECT FALSE;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.is_trace_enabled() RETURNS boolean
    LANGUAGE sql
    AS $$
    SELECT TRUE;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.list_native_jobs(p_tenant_ids text[], p_statuses text[], p_stores text[], p_job_types text[], p_task_selectors jsonb, p_job_keys jsonb, p_parent_job_ids text[], p_root_only boolean, p_metadata_predicates jsonb, p_created_after timestamp with time zone, p_created_before timestamp with time zone, p_before_created_at timestamp with time zone, p_before_tenant_id text, p_before_job_id text, p_limit integer, p_available_routes jsonb, p_now timestamp with time zone, p_include_hidden boolean, p_goal_ids text[], p_cell_ids text[], p_append_keys text[] DEFAULT NULL::text[]) RETURNS TABLE(job_details jsonb, client_payload json, client_payload_revision bigint, initial_payload_digest text)
    LANGUAGE plpgsql
    SET TimeZone = 'UTC'
    AS $$
BEGIN
    IF p_goal_ids IS NOT NULL THEN RAISE EXCEPTION 'legacy goal filter' USING ERRCODE='JGI01'; END IF;
    IF p_tenant_ids IS NULL OR cardinality(p_tenant_ids) = 0 THEN
        RAISE EXCEPTION 'tenant ids are required';
    END IF;
    IF p_limit IS NULL OR p_limit < 1 OR p_limit > 1000 THEN
        RAISE EXCEPTION 'job page limit must be between 1 and 1000';
    END IF;
    IF p_now IS NULL OR jsonb_typeof(p_available_routes) IS DISTINCT FROM 'array'
        OR jsonb_typeof(p_task_selectors) IS DISTINCT FROM 'array'
        OR jsonb_typeof(p_job_keys) IS DISTINCT FROM 'array'
        OR jsonb_typeof(p_metadata_predicates) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'task, key, and metadata filters must be arrays';
    END IF;
    IF p_root_only AND p_parent_job_ids IS NOT NULL THEN
        RAISE EXCEPTION 'root-only and parent job filters cannot be combined';
    END IF;
    IF (p_before_created_at IS NULL) <> (p_before_tenant_id IS NULL)
        OR (p_before_created_at IS NULL) <> (p_before_job_id IS NULL) THEN
        RAISE EXCEPTION 'job cursor fields must be provided together';
    END IF;

    RETURN QUERY
    SELECT CASE WHEN jsonb_array_length(p_available_routes) > 0
        THEN to_jsonb(n) || '{"status":"READY"}'::JSONB ELSE to_jsonb(n) END,
        c.client_payload,c.revision,c.initial_payload_digest FROM pgjobdb.native_jobs n LEFT JOIN pgjobdb.job_client_state c USING(tenant_id,job_id)
    WHERE (p_append_keys IS NULL OR cardinality(p_append_keys)=0 OR n.append_key=ANY(p_append_keys)) AND n.tenant_id = ANY(p_tenant_ids) AND n.cell_id=ANY(p_cell_ids)
      AND (p_include_hidden OR EXISTS (SELECT 1 FROM pgjobdb.job_facts f
          WHERE f.tenant_id=n.tenant_id AND f.job_id=n.job_id AND f.hidden_at IS NULL))
      AND (p_statuses IS NULL OR (CASE WHEN jsonb_array_length(p_available_routes) > 0
          THEN 'READY' ELSE n.status END) = ANY(p_statuses))
      AND (jsonb_array_length(p_available_routes) = 0 OR EXISTS (
          SELECT 1 FROM pgjobdb.jobs j
          CROSS JOIN LATERAL pgjobdb.effective_native_route(j, p_now) route
          WHERE j.tenant_id = n.tenant_id AND j.job_id = n.job_id
            AND pgjobdb.job_status_at(j, p_now) = 'READY'
            AND EXISTS (SELECT 1 FROM jsonb_array_elements(p_available_routes) selector(item)
                WHERE selector.item->>'job_type' = route.effective_job_type
                  AND COALESCE(selector.item->>'task_type', '') = COALESCE(route.effective_task_type, ''))
      ))
      AND (p_stores IS NULL OR n.store = ANY(p_stores))
      AND (
          (p_job_types IS NULL AND jsonb_array_length(p_task_selectors) = 0)
          OR n.job_type = ANY(COALESCE(p_job_types, ARRAY[]::TEXT[]))
          OR (n.work_kind = 'TASK' AND EXISTS (
              SELECT 1 FROM jsonb_array_elements(p_task_selectors) AS selector(item)
              WHERE selector.item->>'job_type' = n.route_job_type
                AND selector.item->>'task_type' = n.task_type
          ))
      )
      AND (jsonb_array_length(p_job_keys) = 0 OR EXISTS (
          SELECT 1 FROM jsonb_array_elements(p_job_keys) AS key(item)
          WHERE key.item->>'tenant_id' = n.tenant_id
            AND key.item->>'job_id' = n.job_id
      ))
      AND (p_parent_job_ids IS NULL OR n.parent_job_id = ANY(p_parent_job_ids))
      AND (NOT p_root_only OR n.parent_job_id IS NULL)
      AND NOT EXISTS (
          SELECT 1 FROM jsonb_array_elements(p_metadata_predicates) AS predicate(item)
          WHERE NOT EXISTS (
              SELECT 1 FROM jsonb_array_elements(predicate.item->'values') AS value(item)
              WHERE n.app_metadata #> ARRAY(
                  SELECT jsonb_array_elements_text(predicate.item->'path')
              ) = value.item
          )
      )
      AND (p_created_after IS NULL OR n.created_at > p_created_after)
      AND (p_created_before IS NULL OR n.created_at < p_created_before)
      AND (p_before_created_at IS NULL
        OR (n.created_at, n.tenant_id, n.job_id)
          < (p_before_created_at, p_before_tenant_id, p_before_job_id))
    ORDER BY n.created_at DESC, n.tenant_id DESC, n.job_id DESC
    LIMIT p_limit;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.normalize_wait_for(p_tenant_id text, p_wait_for text[]) RETURNS text[]
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_input TEXT[] := COALESCE(p_wait_for, ARRAY[]::TEXT[]);
    v_clean TEXT[];
    v_missing TEXT[];
BEGIN
    IF array_length(v_input, 1) IS NULL THEN
        RETURN ARRAY[]::TEXT[];
    END IF;

    WITH ordered AS (
        SELECT value AS job_id, ord
        FROM unnest(v_input) WITH ORDINALITY AS w(value, ord)
        WHERE value IS NOT NULL
    )
    SELECT
        COALESCE(array_agg(o.job_id ORDER BY ord)
                 FILTER (WHERE j.job_id IS NOT NULL), ARRAY[]::TEXT[]),
        array_agg(o.job_id ORDER BY ord)
            FILTER (WHERE j.job_id IS NULL AND ja.job_id IS NULL)
    INTO v_clean, v_missing
    FROM ordered o
    LEFT JOIN pgjobdb.jobs j ON j.tenant_id = p_tenant_id AND j.job_id = o.job_id
    LEFT JOIN pgjobdb.jobs_archive ja ON ja.tenant_id = p_tenant_id AND ja.job_id = o.job_id;

    IF v_missing IS NOT NULL THEN
        RAISE EXCEPTION 'wait_for references unknown jobs in tenant %: %', p_tenant_id, v_missing;
    END IF;

    RETURN v_clean;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.prepare_job(t text, j text, r text, prior text, sharing boolean, descr text, deps jsonb, requested_cell text, requested_repo text, target_id text, target_name text, target_repo text, parent_id text, selected text DEFAULT NULL::text) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE p pgjobdb.job_preparations%ROWTYPE;
BEGIN
 IF sharing IS DISTINCT FROM FALSE OR selected IS NOT NULL THEN RAISE EXCEPTION 'legacy goal selector' USING ERRCODE='JGI01'; END IF;
 IF COALESCE(btrim(t),'')='' OR COALESCE(descr,'')='' THEN RAISE EXCEPTION 'invalid preparation' USING ERRCODE='JGI01'; END IF;
 PERFORM pgjobdb._validate_dependencies(deps);
 PERFORM pgjobdb._goal_lock(t);
 SELECT * INTO p FROM pgjobdb.job_preparations WHERE tenant_id=t AND ((j IS NOT NULL AND job_id=j) OR (r IS NOT NULL AND request_id=r)) ORDER BY job_id LIMIT 1;
 IF FOUND THEN
  IF p.selected_goal_id IS NOT NULL OR p.cell_id<>target_id OR p.cell_repo<>target_repo OR p.parent_job_id<>parent_id OR pgjobdb._exact_preparation_descriptor(p.descriptor)<>pgjobdb._exact_preparation_descriptor(descr) OR p.prior_job_id IS DISTINCT FROM prior OR p.share_goal<>sharing OR p.dependencies<>deps
   OR (j IS NOT NULL AND p.job_id<>j) OR (r IS NOT NULL AND p.request_id IS DISTINCT FROM r)
   OR EXISTS(SELECT 1 FROM pgjobdb.job_preparations x WHERE x.tenant_id=t AND x.request_id=r AND x.job_id<>p.job_id)
  THEN RAISE EXCEPTION '%',pgjobdb._preparation_mismatch(p.descriptor,descr) USING ERRCODE='JGM01'; END IF;
  RETURN jsonb_build_object('Key',jsonb_build_object('tenantId',t,'jobId',p.job_id),'Published',p.published,'Target',jsonb_build_object('cellId',p.cell_id,'cell',p.cell_name,'cellRepo',p.cell_repo));
 END IF;
 IF j IS NOT NULL AND EXISTS(SELECT 1 FROM pgjobdb.job_facts WHERE tenant_id=t AND job_id=j) THEN RAISE EXCEPTION 'destination already exists without preparation' USING ERRCODE='JGM01'; END IF;
 IF prior IS NOT NULL AND NOT EXISTS(SELECT 1 FROM pgjobdb.job_facts WHERE tenant_id=t AND job_id=prior AND record_kind='EXECUTION') THEN
  RAISE EXCEPTION 'source job not found' USING ERRCODE='JJN01';
 END IF;
 j:=COALESCE(j,gen_random_uuid()::TEXT);
 INSERT INTO pgjobdb.job_preparations(tenant_id,job_id,request_id,prior_job_id,share_goal,descriptor,dependencies,published,requested_cell,requested_repo,cell_id,cell_name,cell_repo,parent_job_id) VALUES(t,j,r,prior,FALSE,descr,deps,FALSE,requested_cell,requested_repo,target_id,target_name,target_repo,parent_id);
 RETURN jsonb_build_object('Key',jsonb_build_object('tenantId',t,'jobId',j),'Published',FALSE,'Target',jsonb_build_object('cellId',target_id,'cell',target_name,'cellRepo',target_repo));
END $$;

CREATE OR REPLACE FUNCTION pgjobdb.release_append(p_tenant text, p_job text, p_lease text) RETURNS void
    LANGUAGE sql
    AS $$
 UPDATE pgjobdb.jobs SET lease_id=NULL,lease_worker_id=NULL,lease_expires_at='-infinity',lease_route_job_type=NULL,lease_work_kind=NULL,lease_task_type=NULL
 WHERE tenant_id=p_tenant AND job_id=p_job AND lease_id=p_lease;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.renew_native_lease(p_tenant_id text, p_job_id text, p_lease_id text, p_worker_id text, p_additional_seconds integer) RETURNS timestamp with time zone
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pgjobdb.jobs j
        WHERE j.tenant_id = p_tenant_id AND j.job_id = p_job_id
          AND j.lease_id = p_lease_id AND j.lease_worker_id = p_worker_id
          AND j.route_job_type IS NOT NULL) THEN
        RAISE EXCEPTION 'native lease not found';
    END IF;
    RETURN pgjobdb._extend_lease(
        p_tenant_id, p_job_id, p_lease_id, p_worker_id, p_additional_seconds
    );
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.reschedule_native_job(p_tenant_id text, p_job_id text, p_lease_id text, p_worker_id text, p_route_job_type text, p_work_kind text, p_task_type text, p_resume_job_type text, p_task_input_ordinal bigint, p_task_output_ordinal bigint, p_task_input_hash text, p_wait_for text[], p_available_at timestamp with time zone, p_alternate_job_type text, p_alternate_task_type text, p_alternate_after_seconds double precision, p_client_mode text, p_client_value json, p_client_expected bigint, p_wait_until_is_deadline boolean, p_dependency_wait jsonb DEFAULT NULL::jsonb) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_locked pgjobdb.jobs_with_status%ROWTYPE;
    v_active pgjobdb.jobs%ROWTYPE;
    v_wait_for TEXT[];
    v_now TIMESTAMPTZ := pgjobdb.scheduler_now();
BEGIN
    PERFORM pgjobdb._goal_lock(p_tenant_id);
    IF p_wait_until_is_deadline IS NULL OR (p_wait_until_is_deadline
        AND (COALESCE(cardinality(p_wait_for), 0) = 0 OR p_available_at IS NULL)) THEN
        RAISE EXCEPTION 'dependency deadline requires wait-for jobs and available-at';
    END IF;
    IF p_worker_id IS NULL OR p_worker_id = '' OR p_route_job_type IS NULL
        OR p_route_job_type = '' THEN
        RAISE EXCEPTION 'worker id and route job type are required';
    END IF;
    IF p_work_kind = 'JOB' THEN
        IF p_task_type IS NOT NULL OR p_resume_job_type IS NOT NULL
            OR p_task_input_ordinal IS NOT NULL OR p_task_output_ordinal IS NOT NULL
            OR p_task_input_hash IS NOT NULL THEN
            RAISE EXCEPTION 'job route cannot carry task coordinates';
        END IF;
    ELSIF p_work_kind = 'TASK' THEN
        IF p_task_type IS NULL OR p_task_type = ''
            OR p_resume_job_type IS NULL OR p_resume_job_type = ''
            OR p_task_input_ordinal IS NULL OR p_task_input_ordinal < 0
            OR p_task_output_ordinal IS NULL OR p_task_output_ordinal < 0
            OR p_task_input_hash IS NULL OR p_task_input_hash = '' THEN
            RAISE EXCEPTION 'task route requires complete coordinates';
        END IF;
    ELSE
        RAISE EXCEPTION 'work kind must be JOB or TASK';
    END IF;
    BEGIN
        IF p_alternate_job_type IS NULL THEN
            IF p_alternate_task_type IS NOT NULL OR p_alternate_after_seconds IS NOT NULL THEN
                RAISE EXCEPTION 'cleared alternate route cannot have task or delay';
            END IF;
        ELSIF p_alternate_job_type = '' OR p_alternate_after_seconds IS NULL
            OR p_alternate_after_seconds < 0 OR p_alternate_after_seconds >= 'Infinity'::DOUBLE PRECISION
            OR (p_alternate_task_type IS NOT NULL AND p_alternate_task_type = '') THEN
            RAISE EXCEPTION 'invalid alternate route';
        END IF;
        IF p_alternate_task_type IS NOT NULL AND p_work_kind <> 'TASK' THEN
            RAISE EXCEPTION 'alternate task route requires task coordinates';
        END IF;
    END;
    IF p_job_id = ANY(COALESCE(p_wait_for, ARRAY[]::TEXT[])) THEN
        RAISE EXCEPTION 'job cannot wait for itself';
    END IF;

    IF p_lease_id IS NULL THEN
        IF p_client_mode IS NOT NULL OR p_client_value IS NOT NULL OR p_client_expected IS NOT NULL THEN RAISE EXCEPTION 'client payload updates require a lease' USING ERRCODE='JCP01';END IF;
        v_locked := pgjobdb._lock_job_for_status(
            p_tenant_id, p_job_id, 'READY', NULL,
            format('native job %s/%s is not unheld', p_tenant_id, p_job_id)
        );
    ELSE
        v_locked := pgjobdb._lock_job_for_status(
            p_tenant_id, p_job_id, 'ACTIVE', p_lease_id,
            format('native lease not active for job %s/%s', p_tenant_id, p_job_id)
        );
    END IF;
    SELECT * INTO v_active FROM pgjobdb.jobs j
    WHERE j.tenant_id = p_tenant_id AND j.job_id = p_job_id FOR UPDATE;
    IF v_active.route_job_type IS NULL THEN
        RAISE EXCEPTION 'native job state is missing';
    END IF;
    IF p_lease_id IS NOT NULL AND v_active.lease_worker_id IS DISTINCT FROM p_worker_id THEN
        RAISE EXCEPTION 'native lease owner mismatch';
    END IF;
    IF v_active.cancel_requested THEN
        RAISE EXCEPTION 'cancelled job cannot be rescheduled';
    END IF;
    IF p_lease_id IS NOT NULL AND v_active.lease_expires_at<=pgjobdb.scheduler_now() THEN RAISE EXCEPTION 'native lease not active';END IF;
    PERFORM pgjobdb._update_client_payload(p_tenant_id,p_job_id,p_client_mode,p_client_value,p_client_expected);
    IF p_dependency_wait IS NOT NULL AND (cardinality(p_wait_for)>0 OR p_available_at IS NOT NULL OR p_alternate_job_type IS NOT NULL) THEN
        RAISE EXCEPTION 'mixed structured and legacy wait' USING ERRCODE='JGI01';
    END IF;
    PERFORM pgjobdb._cancel_waits(p_tenant_id,p_job_id,p_dependency_wait->>'waitId');
    IF p_dependency_wait IS NOT NULL THEN PERFORM pgjobdb._register_wait(p_tenant_id,p_job_id,p_dependency_wait); END IF;
    v_wait_for := pgjobdb.normalize_wait_for(p_tenant_id, p_wait_for);

    -- Admission and dependency registration can wait for locks. Relative routes
    -- start from the database clock after those waits have completed.
    v_now := pgjobdb.scheduler_now();
    IF p_lease_id IS NOT NULL AND v_active.lease_expires_at <= v_now THEN
        RAISE EXCEPTION 'native lease not active';
    END IF;

    UPDATE pgjobdb.jobs j SET
        dependency_wait_id = p_dependency_wait->>'waitId',
        route_job_type = p_route_job_type,
        work_kind = p_work_kind,
        task_type = p_task_type,
        resume_job_type = p_resume_job_type,
        task_input_ordinal = p_task_input_ordinal,
        task_output_ordinal = p_task_output_ordinal,
        task_input_hash = p_task_input_hash,
        wait_for = v_wait_for,
        available_at = CASE WHEN p_wait_until_is_deadline AND cardinality(v_wait_for) = 0 THEN v_now ELSE COALESCE(p_available_at, v_now) END,
        wait_until_is_deadline = p_wait_until_is_deadline AND cardinality(v_wait_for) > 0,
        alternate_job_type = p_alternate_job_type,
        alternate_task_type = p_alternate_task_type,
        alternate_after_seconds = p_alternate_after_seconds,
        alternate_at = CASE WHEN p_alternate_job_type IS NOT NULL
            THEN v_now + make_interval(secs => p_alternate_after_seconds) END,
        lease_id = NULL,
        lease_worker_id = NULL,
        lease_route_job_type = NULL, lease_work_kind = NULL, lease_task_type = NULL,
        lease_expires_at = '-infinity',
        consecutive_expirations = 0, crash_budget_remaining=pgjobdb.crash_concern_threshold(),
        resource_not_before_ns=NULL, resource_not_before=NULL, resource_deadline=NULL, resource_resume=NULL
    WHERE j.tenant_id = p_tenant_id AND j.job_id = p_job_id;
    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.set_crash_concern_threshold(p_threshold integer) RETURNS integer
    LANGUAGE plpgsql
    AS $$
BEGIN
 IF p_threshold IS NULL OR p_threshold<=0 THEN RAISE EXCEPTION 'threshold must be positive'; END IF;
 UPDATE pgjobdb.resource_configuration SET crash_allowance=p_threshold WHERE singleton;
 IF NOT FOUND THEN RAISE EXCEPTION 'missing crash default'; END IF;
 RETURN p_threshold;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb.set_notify(enabled boolean) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF enabled IS NULL THEN
        RAISE EXCEPTION 'enabled flag cannot be NULL';
    END IF;

    EXECUTE format(
        'CREATE OR REPLACE FUNCTION pgjobdb.is_notify_enabled() RETURNS BOOLEAN LANGUAGE plpgsql AS %L',
        CASE WHEN enabled THEN 'BEGIN RETURN TRUE; END;' ELSE 'BEGIN RETURN FALSE; END;' END
    );

    RETURN enabled;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.set_trace(enabled boolean) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF enabled IS NULL THEN
        RAISE EXCEPTION 'enabled flag cannot be NULL';
    END IF;

    EXECUTE format(
        'CREATE OR REPLACE FUNCTION pgjobdb.is_trace_enabled() RETURNS BOOLEAN LANGUAGE plpgsql AS %L',
        CASE WHEN enabled THEN 'BEGIN RETURN TRUE; END;' ELSE 'BEGIN RETURN FALSE; END;' END
    );

    RETURN enabled;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.submit_native_job(p_tenant_id text, p_job_id text, p_worker_id text, p_job_type text, p_run_policy jsonb, p_app_metadata jsonb, p_schema_hash text, p_parent_job_id text, p_wait_for text[], p_available_at timestamp with time zone, p_expires_at timestamp with time zone, p_client_mode text, p_client_value json, p_goal_id text, p_share_goal boolean, p_dependencies jsonb, p_cell jsonb, p_selected_goal_id text DEFAULT NULL::text, p_append_key text DEFAULT NULL::text, p_append_gen bigint DEFAULT NULL::bigint) RETURNS TABLE(job_id text, created boolean)
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_inserted INTEGER;
    v_restart_source TEXT;
    v_preparation pgjobdb.job_preparations%ROWTYPE;
    v_parent_hidden TIMESTAMPTZ;
    v_initial JSON;
    v_digest TEXT;
    v_existing pgjobdb.job_facts%ROWTYPE;
    v_expires_at TIMESTAMPTZ := COALESCE(p_expires_at, 'infinity');
BEGIN
    IF p_goal_id IS NOT NULL OR p_share_goal IS DISTINCT FROM FALSE OR p_selected_goal_id IS NOT NULL THEN
        RAISE EXCEPTION 'legacy goal selector' USING ERRCODE='JGI01';
    END IF;
    PERFORM pgjobdb._goal_lock(p_tenant_id);
    IF p_tenant_id IS NULL OR p_tenant_id = '' OR p_job_id IS NULL OR p_job_id = ''
        OR p_worker_id IS NULL OR p_worker_id = '' OR p_job_type IS NULL
        OR p_job_type = '' THEN
        RAISE EXCEPTION 'tenant, job, worker, and job type are required';
    END IF;
    IF jsonb_typeof(p_run_policy) IS DISTINCT FROM 'object'
        OR jsonb_typeof(p_app_metadata) IS DISTINCT FROM 'object' THEN
        RAISE EXCEPTION 'run policy and app metadata must be JSON objects';
    END IF;
    PERFORM pgjobdb._validate_dependencies(p_dependencies);
    IF cardinality(p_wait_for)>0 AND jsonb_array_length(p_dependencies)>0 THEN RAISE EXCEPTION 'mixed dependencies' USING ERRCODE='JGI01'; END IF;
    SELECT * INTO v_preparation FROM pgjobdb.job_preparations prep WHERE prep.tenant_id=p_tenant_id AND prep.job_id=p_job_id;
    IF FOUND AND (v_preparation.selected_goal_id IS NOT NULL OR v_preparation.share_goal OR v_preparation.dependencies<>p_dependencies) THEN
        RAISE EXCEPTION 'publication differs from preparation' USING ERRCODE='JGM01';
    END IF;
    v_restart_source:=nullif(p_cell->>'restartSourceJobId','');
    IF v_restart_source IS DISTINCT FROM v_preparation.prior_job_id THEN
        RAISE EXCEPTION 'restart source differs from preparation' USING ERRCODE='JGM01';
    END IF;
    -- Hold a shared identity lock through child creation. Deletion takes the
    -- conflicting lock, closing the gap after core's initial lease validation.
    IF p_parent_job_id IS NOT NULL THEN
        SELECT parent.hidden_at INTO v_parent_hidden FROM pgjobdb.job_facts parent
        WHERE parent.tenant_id=p_tenant_id AND parent.job_id=p_parent_job_id FOR SHARE;
        IF FOUND AND v_parent_hidden IS NOT NULL THEN
            RAISE EXCEPTION 'parent job was deleted' USING ERRCODE='JDL01';
        END IF;
    END IF;
    v_initial:=pgjobdb._client_update_value(NULL,p_client_mode,p_client_value);
    v_digest:=encode(sha256(convert_to(pgjobdb._canonical_client_json(v_initial),'UTF8')),'hex');

    INSERT INTO pgjobdb.job_facts (
        restart_source_job_id, cell_id, cell_name, cell_repo, initial_dependencies, tenant_id, job_id, job_type, run_policy, app_metadata, schema_hash,
        parent_job_id, created_by_worker_id, expires_at, append_key, append_gen
    ) VALUES (
        v_restart_source, p_cell->>'cellId',p_cell->>'cell',p_cell->>'cellRepo', p_dependencies, p_tenant_id, p_job_id, p_job_type, p_run_policy, p_app_metadata,
        p_schema_hash, p_parent_job_id, p_worker_id, v_expires_at, p_append_key, CASE WHEN p_append_key IS NOT NULL THEN p_append_gen END
    ) ON CONFLICT ON CONSTRAINT job_facts_pkey DO NOTHING;
    GET DIAGNOSTICS v_inserted = ROW_COUNT;

    IF v_inserted = 0 THEN
        SELECT * INTO v_existing FROM pgjobdb.job_facts f
        WHERE f.tenant_id = p_tenant_id AND f.job_id = p_job_id;
        IF v_existing.initial_dependencies IS DISTINCT FROM p_dependencies THEN RAISE EXCEPTION 'different dependencies' USING ERRCODE='JGM01'; END IF;
        IF v_existing.cell_id IS DISTINCT FROM p_cell->>'cellId' OR v_existing.cell_repo IS DISTINCT FROM p_cell->>'cellRepo'
            OR v_existing.append_key IS DISTINCT FROM p_append_key
            OR v_existing.append_gen IS DISTINCT FROM (CASE WHEN p_append_key IS NOT NULL THEN p_append_gen END)
            OR v_existing.job_type IS DISTINCT FROM p_job_type
            OR v_existing.run_policy IS DISTINCT FROM p_run_policy
            OR v_existing.app_metadata IS DISTINCT FROM p_app_metadata
            OR v_existing.schema_hash IS DISTINCT FROM p_schema_hash
            OR v_existing.restart_source_job_id IS DISTINCT FROM v_restart_source
            OR v_existing.parent_job_id IS DISTINCT FROM p_parent_job_id
            OR v_existing.expires_at IS DISTINCT FROM v_expires_at THEN
            RAISE EXCEPTION 'job id already exists with different immutable facts';
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pgjobdb.job_client_state c
            WHERE c.tenant_id = p_tenant_id AND c.job_id = p_job_id AND c.initial_payload_digest=v_digest) THEN
            RAISE EXCEPTION 'initial client payload differs or is missing';
        END IF;
        RETURN QUERY SELECT p_job_id, FALSE;
        RETURN;
    END IF;

    INSERT INTO pgjobdb.jobs (
        tenant_id, job_id, wait_for, available_at, expires_at,
        route_job_type, work_kind
    ) VALUES (
        p_tenant_id, p_job_id,
        pgjobdb.normalize_wait_for(p_tenant_id, p_wait_for),
        COALESCE(p_available_at, pgjobdb.scheduler_now()), v_expires_at,
        p_job_type, 'JOB'
    );
    INSERT INTO pgjobdb.job_client_state VALUES(p_tenant_id,p_job_id,v_initial,CASE WHEN v_initial IS NULL THEN 0 ELSE 1 END,v_digest);
    IF jsonb_array_length(p_dependencies)>0 THEN
        PERFORM pgjobdb._register_wait(p_tenant_id,p_job_id,jsonb_build_object('waitId','submission','dependencies',p_dependencies),TRUE);
        UPDATE pgjobdb.jobs j SET dependency_wait_id='submission' WHERE j.tenant_id=p_tenant_id AND j.job_id=p_job_id;
    END IF;
    UPDATE pgjobdb.job_preparations prep SET published=TRUE WHERE prep.tenant_id=p_tenant_id AND prep.job_id=p_job_id;
    RETURN QUERY SELECT p_job_id, TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION pgjobdb.validate_native_lease(p_tenant_id text, p_job_id text, p_lease_id text, p_worker_id text) RETURNS TABLE(tenant_id text, job_id text, lease_id text, lease_expires_at timestamp with time zone, job_type text, route_job_type text, work_kind text, task_type text, resume_job_type text, task_input_ordinal bigint, task_output_ordinal bigint, task_input_hash text, run_policy jsonb, client_payload json, client_payload_revision bigint, schema_hash text, goal_id text, cell jsonb, crash_budget_remaining bigint, resource_resume json)
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF p_worker_id IS NULL OR p_worker_id = '' OR p_lease_id IS NULL OR p_lease_id = '' THEN
        RAISE EXCEPTION 'worker id and lease id are required';
    END IF;
    RETURN QUERY
    SELECT j.tenant_id, j.job_id, j.lease_id, j.lease_expires_at,
        f.job_type, j.lease_route_job_type, j.lease_work_kind, j.lease_task_type,
        j.resume_job_type, j.task_input_ordinal, j.task_output_ordinal,
        j.task_input_hash, f.run_policy, c.client_payload, c.revision, f.schema_hash, j.goal_id, jsonb_build_object('cell',f.cell_name,'cellId',f.cell_id,'cellRepo',f.cell_repo), j.crash_budget_remaining, j.resource_resume
    FROM pgjobdb.jobs j JOIN pgjobdb.job_facts f USING (tenant_id, job_id) LEFT JOIN pgjobdb.job_client_state c USING (tenant_id,job_id)
    WHERE j.tenant_id = p_tenant_id AND j.job_id = p_job_id
      AND j.lease_id = p_lease_id AND j.lease_expires_at > pgjobdb.scheduler_now()
      AND j.lease_worker_id = p_worker_id
      AND j.route_job_type IS NOT NULL AND NOT j.cancel_requested;
END;
$$;

CREATE TABLE pgjobdb.cell_catalog (
    tenant_id text NOT NULL,
    cursor_key bytea NOT NULL
);

CREATE TABLE pgjobdb.cell_configuration (
    tenant_id text NOT NULL,
    cell_id text NOT NULL,
    snapshot bytea NOT NULL
);

CREATE TABLE pgjobdb.cell_names (
    tenant_id text NOT NULL,
    name text NOT NULL COLLATE pg_catalog."C",
    cell_id text NOT NULL
);

CREATE TABLE pgjobdb.cell_requests (
    tenant_id text NOT NULL,
    principal text NOT NULL,
    request_id text NOT NULL,
    descriptor text NOT NULL,
    cell_id text NOT NULL,
    name text NOT NULL,
    repo text NOT NULL,
    description text NOT NULL,
    metadata json NOT NULL,
    revision text NOT NULL,
    created_at_ns bigint NOT NULL
);

CREATE TABLE pgjobdb.cells (
    tenant_id text NOT NULL,
    cell_id text NOT NULL,
    name text NOT NULL COLLATE pg_catalog."C",
    repo text NOT NULL COLLATE pg_catalog."C",
    state text NOT NULL,
    description text NOT NULL,
    metadata json NOT NULL,
    revision text NOT NULL,
    created_at_ns bigint NOT NULL,
    updated_at_ns bigint NOT NULL,
    retired_at_ns bigint,
    archived_at_ns bigint,
    CONSTRAINT cells_state_check CHECK ((state = ANY (ARRAY['ACTIVE'::text, 'RETIRED'::text])))
);

CREATE TABLE pgjobdb.dependency_targets (
    tenant_id text NOT NULL,
    job_id text NOT NULL,
    wait_id text NOT NULL,
    target_kind text NOT NULL,
    target_id text NOT NULL,
    CONSTRAINT dependency_targets_target_kind_check CHECK ((target_kind = ANY (ARRAY['job'::text, 'goal'::text]))),
    CONSTRAINT exact_dependency_target CHECK ((target_kind = 'job'::text))
);

CREATE TABLE pgjobdb.dependency_waits (
    tenant_id text NOT NULL,
    job_id text NOT NULL,
    wait_id text NOT NULL,
    descriptor jsonb NOT NULL,
    deadline timestamp with time zone,
    deadline_exact text GENERATED ALWAYS AS ((outcome ->> 'deadline'::text)) STORED,
    state text NOT NULL,
    outcome jsonb NOT NULL,
    CONSTRAINT dependency_waits_state_check CHECK ((state = ANY (ARRAY['PENDING'::text, 'SATISFIED'::text, 'FAILED'::text, 'TIMED_OUT'::text, 'CANCELLED'::text])))
);

CREATE TABLE pgjobdb.installation (
    name text NOT NULL,
    format_version integer NOT NULL,
    installed_at timestamp with time zone DEFAULT pgjobdb.scheduler_now() NOT NULL,
    CONSTRAINT installation_format_version_check CHECK ((format_version = 18)),
    CONSTRAINT installation_name_check CHECK ((name = 'pgjobdb'::text))
);

CREATE TABLE pgjobdb.job_client_state (
    tenant_id text NOT NULL,
    job_id text NOT NULL,
    client_payload json,
    revision bigint NOT NULL,
    initial_payload_digest text NOT NULL,
    CONSTRAINT job_client_state_client_payload_check CHECK (((client_payload IS NULL) OR (octet_length((client_payload)::text) <= 65536))),
    CONSTRAINT job_client_state_revision_check CHECK ((revision >= 0))
);

CREATE TABLE pgjobdb.job_facts (
    cell_id text NOT NULL,
    cell_name text NOT NULL,
    cell_repo text NOT NULL,
    goal_id text,
    hidden_at timestamp with time zone,
    initial_dependencies jsonb DEFAULT '[]'::jsonb NOT NULL,
    tenant_id text NOT NULL,
    job_id text NOT NULL,
    job_type text NOT NULL,
    run_policy jsonb DEFAULT '{}'::jsonb NOT NULL,
    app_metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    schema_hash text,
    parent_job_id text,
    created_by_worker_id text,
    created_at timestamp with time zone DEFAULT pgjobdb.scheduler_now() NOT NULL,
    expires_at timestamp with time zone DEFAULT 'infinity'::timestamp with time zone NOT NULL,
    append_key text,
    append_gen bigint,
    goal_origin boolean DEFAULT false NOT NULL,
    goal_created_at timestamp with time zone,
    goal_closed_at timestamp with time zone,
    goal_success_job_id text,
    historical_goal_success boolean DEFAULT false NOT NULL,
    record_kind text DEFAULT 'EXECUTION'::text NOT NULL,
    terminal_failure jsonb,
    restart_source_job_id text,
    CONSTRAINT job_facts_app_metadata_check CHECK ((jsonb_typeof(app_metadata) = 'object'::text)),
    CONSTRAINT job_facts_job_type_check CHECK ((job_type <> ''::text)),
    CONSTRAINT job_facts_run_policy_check CHECK ((jsonb_typeof(run_policy) = 'object'::text)),
    CONSTRAINT restart_source_distinct CHECK ((restart_source_job_id <> job_id)),
    CONSTRAINT retained_goal_shape CHECK ((((goal_origin = (goal_created_at IS NOT NULL)) AND (((goal_closed_at IS NULL) AND (goal_success_job_id IS NULL) AND (terminal_failure IS NULL) AND (NOT historical_goal_success)) OR ((goal_closed_at IS NOT NULL) AND (((goal_success_job_id IS NOT NULL) AND (terminal_failure IS NULL) AND (record_kind = 'EXECUTION'::text)) OR ((goal_success_job_id IS NULL) AND (terminal_failure IS NOT NULL) AND (record_kind = ANY (ARRAY['GOAL_FAILURE'::text, 'MIGRATED_GOAL_FAILURE'::text])))))) AND (((record_kind = 'EXECUTION'::text) AND (terminal_failure IS NULL)) OR ((record_kind = ANY (ARRAY['GOAL_FAILURE'::text, 'MIGRATED_GOAL_FAILURE'::text])) AND (NOT goal_origin) AND (job_type = 'jobdb.goal_failure'::text) AND ((terminal_failure ->> 'code'::text) = 'goal_failed'::text) AND ((terminal_failure ->> 'goalId'::text) = goal_id) AND ((terminal_failure ->> 'message'::text) IS NOT NULL) AND (((terminal_failure ->> 'failedAt'::text))::timestamp with time zone = goal_closed_at) AND (jsonb_typeof((terminal_failure -> 'terminalJobIds'::text)) = 'array'::text) AND (jsonb_typeof((terminal_failure -> 'nonTerminalJobIds'::text)) = 'array'::text)))) IS TRUE))
);

CREATE TABLE pgjobdb.job_preparations (
    tenant_id text NOT NULL,
    job_id text NOT NULL,
    goal_id text,
    request_id text,
    prior_job_id text,
    share_goal boolean NOT NULL,
    descriptor text NOT NULL,
    dependencies jsonb NOT NULL,
    published boolean DEFAULT false NOT NULL,
    requested_cell text NOT NULL,
    requested_repo text NOT NULL,
    cell_id text NOT NULL,
    cell_name text NOT NULL,
    cell_repo text NOT NULL,
    parent_job_id text NOT NULL,
    selected_goal_id text,
    receipt jsonb
);

CREATE SEQUENCE pgjobdb.jobs_trace_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE TABLE pgjobdb.jobs_trace (
    trace_id bigint DEFAULT nextval('pgjobdb.jobs_trace_id_seq'::regclass) NOT NULL,
    tenant_id text NOT NULL,
    job_id text NOT NULL,
    event_type text NOT NULL,
    worker_id text NOT NULL,
    event_at timestamp with time zone DEFAULT pgjobdb.scheduler_now() NOT NULL,
    input_data jsonb NOT NULL,
    output_data jsonb
);

CREATE TABLE pgjobdb.lease_events (
    event_id bigint NOT NULL,
    event_type text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    tenant_id text NOT NULL,
    job_id text NOT NULL,
    cell_id text NOT NULL,
    cell_name text NOT NULL,
    cell_repo text NOT NULL,
    goal_id text,
    job_type text NOT NULL,
    route_job_type text NOT NULL,
    route_task_type text,
    lease_id text NOT NULL,
    worker_id text NOT NULL,
    lease_expires_at timestamp with time zone NOT NULL,
    previous_lease_expires_at timestamp with time zone,
    acquisition_source text,
    previous_lease_id text,
    CONSTRAINT lease_events_event_type_check CHECK ((event_type = ANY (ARRAY['lease_acquired'::text, 'lease_renewed'::text]))),
    CONSTRAINT lease_events_source_valid CHECK ((((event_type = 'lease_acquired'::text) AND (acquisition_source IS NOT NULL) AND (acquisition_source = ANY (ARRAY['poll'::text, 'targeted'::text, 'task_completion'::text, 'append'::text])) AND (previous_lease_expires_at IS NULL)) OR ((event_type = 'lease_renewed'::text) AND (acquisition_source IS NULL) AND (previous_lease_id IS NULL) AND (previous_lease_expires_at IS NOT NULL))))
);

CREATE SEQUENCE pgjobdb.lease_events_event_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE pgjobdb.lease_events_event_id_seq OWNED BY pgjobdb.lease_events.event_id;

CREATE VIEW pgjobdb.native_jobs AS
 SELECT f.tenant_id,
    f.job_id,
    f.cell_id,
    f.cell_repo,
    ( SELECT cells.name
           FROM pgjobdb.cells
          WHERE ((cells.tenant_id = f.tenant_id) AND (cells.cell_id = f.cell_id))) AS cell,
    'ACTIVE'::text AS store,
    s.status,
    f.job_type,
    j.route_job_type,
    j.work_kind,
    j.task_type,
    j.resume_job_type,
    j.task_input_ordinal,
    j.task_output_ordinal,
    j.task_input_hash,
    j.alternate_job_type,
    j.alternate_task_type,
    j.alternate_after_seconds,
    j.alternate_at,
    j.wait_for,
    j.available_at,
    NULLIF(j.lease_expires_at, '-infinity'::timestamp with time zone) AS lease_expires_at,
    j.lease_worker_id,
    j.cancel_requested,
    f.run_policy,
    f.app_metadata,
    f.schema_hash,
    f.parent_job_id,
    f.created_at,
    NULLIF(f.expires_at, 'infinity'::timestamp with time zone) AS expires_at,
    NULL::timestamp with time zone AS archived_at,
    NULL::text AS completion_status,
    NULL::text AS completion_detail,
    NULL::text AS completion_error_kind,
    NULL::boolean AS completion_retryable,
    f.goal_id,
    '{}'::text[] AS other_goal_ids,
    f.append_key,
    f.append_gen,
    f.record_kind,
    f.terminal_failure,
    j.crash_budget_remaining,
    j.resource_resume,
    json_build_object('protocolVersion', 1, 'durabilityVersion', 1) AS resource_backoff
   FROM ((pgjobdb.job_facts f
     JOIN pgjobdb.jobs j USING (tenant_id, job_id))
     JOIN pgjobdb.jobs_with_status s USING (tenant_id, job_id))
  WHERE (j.route_job_type IS NOT NULL)
UNION ALL
 SELECT f.tenant_id,
    f.job_id,
    f.cell_id,
    f.cell_repo,
    ( SELECT cells.name
           FROM pgjobdb.cells
          WHERE ((cells.tenant_id = f.tenant_id) AND (cells.cell_id = f.cell_id))) AS cell,
    'ARCHIVED'::text AS store,
        CASE
            WHEN (a.final_cancel_requested OR (a.completion_status = 'cancelled'::text)) THEN 'CANCELLED'::text
            ELSE 'COMPLETED'::text
        END AS status,
    f.job_type,
    a.final_route_job_type AS route_job_type,
    a.final_work_kind AS work_kind,
    a.final_task_type AS task_type,
    a.final_resume_job_type AS resume_job_type,
    a.final_task_input_ordinal AS task_input_ordinal,
    a.final_task_output_ordinal AS task_output_ordinal,
    a.final_task_input_hash AS task_input_hash,
    a.final_alternate_job_type AS alternate_job_type,
    a.final_alternate_task_type AS alternate_task_type,
    a.final_alternate_after_seconds AS alternate_after_seconds,
    a.final_alternate_at AS alternate_at,
    a.final_wait_for AS wait_for,
    a.final_available_at AS available_at,
    NULLIF(a.final_lease_expires_at, '-infinity'::timestamp with time zone) AS lease_expires_at,
    a.final_lease_worker_id AS lease_worker_id,
    a.final_cancel_requested AS cancel_requested,
    f.run_policy,
    f.app_metadata,
    f.schema_hash,
    f.parent_job_id,
    f.created_at,
    NULLIF(f.expires_at, 'infinity'::timestamp with time zone) AS expires_at,
    a.archived_at,
    a.completion_status,
    a.completion_detail,
    a.completion_error_kind,
    a.completion_retryable,
    f.goal_id,
    '{}'::text[] AS other_goal_ids,
    f.append_key,
    f.append_gen,
    f.record_kind,
    f.terminal_failure,
    a.crash_budget_remaining,
    a.resource_resume,
    json_build_object('protocolVersion', 1, 'durabilityVersion', 1) AS resource_backoff
   FROM (pgjobdb.job_facts f
     JOIN pgjobdb.jobs_archive a USING (tenant_id, job_id))
  WHERE ((a.final_route_job_type IS NOT NULL) OR (f.record_kind <> 'EXECUTION'::text));

CREATE TABLE pgjobdb.resource_configuration (
    singleton boolean DEFAULT true NOT NULL,
    protocol_version integer NOT NULL,
    crash_allowance bigint NOT NULL,
    CONSTRAINT resource_configuration_crash_allowance_check CHECK (((crash_allowance >= 1) AND (crash_allowance <= 2147483647))),
    CONSTRAINT resource_configuration_protocol_version_check CHECK ((protocol_version = 1)),
    CONSTRAINT resource_configuration_singleton_check CHECK (singleton)
);

CREATE TABLE pgjobdb.resource_receipts (
    tenant_id text NOT NULL,
    job_id text NOT NULL,
    lease_id text NOT NULL,
    request_id text NOT NULL,
    worker_id text NOT NULL,
    request bytea NOT NULL,
    receipt bytea NOT NULL
);

CREATE TABLE pgjobdb.resource_sequences (
    tenant_id text NOT NULL,
    job_id text NOT NULL,
    invocation_digest bytea NOT NULL,
    invocation text NOT NULL,
    attempt integer NOT NULL,
    reason text NOT NULL,
    count bigint NOT NULL,
    policy bytea NOT NULL,
    allowance bigint NOT NULL,
    CONSTRAINT resource_sequences_allowance_check CHECK ((allowance > 0)),
    CONSTRAINT resource_sequences_count_check CHECK ((count > 0))
);

ALTER TABLE ONLY pgjobdb.lease_events ALTER COLUMN event_id SET DEFAULT nextval('pgjobdb.lease_events_event_id_seq'::regclass);

ALTER TABLE ONLY pgjobdb.cell_catalog
    ADD CONSTRAINT cell_catalog_pkey PRIMARY KEY (tenant_id);

ALTER TABLE ONLY pgjobdb.cell_configuration
    ADD CONSTRAINT cell_configuration_pkey PRIMARY KEY (tenant_id, cell_id);

ALTER TABLE ONLY pgjobdb.cell_names
    ADD CONSTRAINT cell_names_pkey PRIMARY KEY (tenant_id, name);

ALTER TABLE ONLY pgjobdb.cell_requests
    ADD CONSTRAINT cell_requests_pkey PRIMARY KEY (tenant_id, principal, request_id);

ALTER TABLE ONLY pgjobdb.cells
    ADD CONSTRAINT cells_pkey PRIMARY KEY (tenant_id, cell_id);

ALTER TABLE ONLY pgjobdb.cells
    ADD CONSTRAINT cells_tenant_id_name_key UNIQUE (tenant_id, name);

ALTER TABLE ONLY pgjobdb.cells
    ADD CONSTRAINT cells_tenant_id_repo_key UNIQUE (tenant_id, repo);

ALTER TABLE ONLY pgjobdb.dependency_targets
    ADD CONSTRAINT dependency_targets_pkey PRIMARY KEY (tenant_id, job_id, wait_id, target_kind, target_id);

ALTER TABLE ONLY pgjobdb.dependency_waits
    ADD CONSTRAINT dependency_waits_pkey PRIMARY KEY (tenant_id, job_id, wait_id);

ALTER TABLE ONLY pgjobdb.installation
    ADD CONSTRAINT installation_pkey PRIMARY KEY (name);

ALTER TABLE ONLY pgjobdb.job_client_state
    ADD CONSTRAINT job_client_state_pkey PRIMARY KEY (tenant_id, job_id);

ALTER TABLE ONLY pgjobdb.job_facts
    ADD CONSTRAINT job_facts_pkey PRIMARY KEY (tenant_id, job_id);

ALTER TABLE ONLY pgjobdb.job_preparations
    ADD CONSTRAINT job_preparations_pkey PRIMARY KEY (tenant_id, job_id);

ALTER TABLE ONLY pgjobdb.jobs_archive
    ADD CONSTRAINT jobs_archive_pkey PRIMARY KEY (tenant_id, job_id);

ALTER TABLE ONLY pgjobdb.jobs
    ADD CONSTRAINT jobs_pkey PRIMARY KEY (tenant_id, job_id);

ALTER TABLE ONLY pgjobdb.jobs_trace
    ADD CONSTRAINT jobs_trace_pkey PRIMARY KEY (trace_id);

ALTER TABLE ONLY pgjobdb.lease_events
    ADD CONSTRAINT lease_events_pkey PRIMARY KEY (event_id);

ALTER TABLE ONLY pgjobdb.resource_configuration
    ADD CONSTRAINT resource_configuration_pkey PRIMARY KEY (singleton);

ALTER TABLE ONLY pgjobdb.resource_receipts
    ADD CONSTRAINT resource_receipts_pkey PRIMARY KEY (tenant_id, job_id, lease_id, request_id);

ALTER TABLE ONLY pgjobdb.resource_sequences
    ADD CONSTRAINT resource_sequences_pkey PRIMARY KEY (tenant_id, job_id, invocation_digest, attempt, reason);

CREATE INDEX dependency_target_idx ON pgjobdb.dependency_targets USING btree (tenant_id, target_kind, target_id);

CREATE UNIQUE INDEX facts_goal_closure_idx ON pgjobdb.job_facts USING btree (tenant_id, goal_id) WHERE (goal_closed_at IS NOT NULL);

CREATE INDEX facts_goal_idx ON pgjobdb.job_facts USING btree (tenant_id, goal_id, job_id);

CREATE UNIQUE INDEX facts_goal_origin_idx ON pgjobdb.job_facts USING btree (tenant_id, goal_id COLLATE "C") WHERE goal_origin;

CREATE INDEX idx_jobs_archive_metadata_gin ON pgjobdb.jobs_archive USING gin (metadata);

CREATE INDEX idx_jobs_metadata_gin ON pgjobdb.jobs USING gin (metadata);

CREATE INDEX idx_jobs_tenant_cancelled ON pgjobdb.jobs USING btree (tenant_id, created_at) WHERE (cancel_requested = true);

CREATE INDEX idx_jobs_tenant_ready_work ON pgjobdb.jobs USING btree (tenant_id, route_job_type, task_type, created_at) WHERE (NOT cancel_requested);

CREATE INDEX idx_jobs_tenant_waitfor ON pgjobdb.jobs USING btree (tenant_id, job_id) INCLUDE (wait_for);

CREATE INDEX idx_trace_tenant_job_event ON pgjobdb.jobs_trace USING btree (tenant_id, job_id, event_at DESC);

CREATE UNIQUE INDEX job_facts_append_idx ON pgjobdb.job_facts USING btree (tenant_id, cell_id, job_type, append_key, append_gen) WHERE (append_key IS NOT NULL);

CREATE INDEX job_facts_cell_idx ON pgjobdb.job_facts USING btree (tenant_id, cell_id);

CREATE INDEX job_facts_created_idx ON pgjobdb.job_facts USING btree (created_at DESC, tenant_id DESC, job_id DESC);

CREATE INDEX job_facts_metadata_idx ON pgjobdb.job_facts USING gin (app_metadata jsonb_path_ops);

CREATE INDEX job_facts_parent_idx ON pgjobdb.job_facts USING btree (tenant_id, parent_job_id) WHERE (parent_job_id IS NOT NULL);

CREATE INDEX jobs_native_route_idx ON pgjobdb.jobs USING btree (route_job_type, work_kind, task_type, available_at) WHERE (route_job_type IS NOT NULL);

CREATE UNIQUE INDEX lease_events_acquisition_idx ON pgjobdb.lease_events USING btree (tenant_id, job_id, lease_id) WHERE (event_type = 'lease_acquired'::text);

CREATE INDEX lease_events_cell_idx ON pgjobdb.lease_events USING btree (tenant_id, cell_id, occurred_at DESC, event_id DESC);

CREATE INDEX lease_events_job_idx ON pgjobdb.lease_events USING btree (tenant_id, job_id, occurred_at DESC, event_id DESC);

CREATE INDEX lease_events_lease_idx ON pgjobdb.lease_events USING btree (tenant_id, lease_id, occurred_at DESC, event_id DESC);

CREATE INDEX lease_events_time_idx ON pgjobdb.lease_events USING btree (tenant_id, occurred_at DESC, event_id DESC);

CREATE INDEX lease_events_type_idx ON pgjobdb.lease_events USING btree (tenant_id, event_type, occurred_at DESC, event_id DESC);

CREATE INDEX lease_events_worker_idx ON pgjobdb.lease_events USING btree (tenant_id, worker_id, occurred_at DESC, event_id DESC);

CREATE INDEX preparation_cell_idx ON pgjobdb.job_preparations USING btree (tenant_id, cell_id) WHERE (NOT published);

CREATE UNIQUE INDEX preparation_request_idx ON pgjobdb.job_preparations USING btree (tenant_id, request_id) WHERE (request_id IS NOT NULL);

CREATE INDEX target_discovery_idx ON pgjobdb.dependency_targets USING btree (tenant_id, target_kind, target_id, job_id COLLATE "C", wait_id COLLATE "C");

CREATE INDEX wait_deadline_idx ON pgjobdb.dependency_waits USING btree (tenant_id, deadline) WHERE (state = 'PENDING'::text);

CREATE INDEX wait_due_idx ON pgjobdb.dependency_waits USING btree (deadline, tenant_id) WHERE ((state = 'PENDING'::text) AND (deadline IS NOT NULL));

CREATE INDEX waits_consumer_discovery_idx ON pgjobdb.dependency_waits USING btree (tenant_id, job_id COLLATE "C", state, wait_id COLLATE "C");

CREATE INDEX waits_discovery_idx ON pgjobdb.dependency_waits USING btree (tenant_id, job_id COLLATE "C", wait_id COLLATE "C");

CREATE TRIGGER archive_goal_identity BEFORE INSERT OR UPDATE ON pgjobdb.jobs_archive FOR EACH ROW EXECUTE FUNCTION pgjobdb._archive_goal_identity();

CREATE TRIGGER archive_resource_state BEFORE INSERT ON pgjobdb.jobs_archive FOR EACH ROW EXECUTE FUNCTION pgjobdb._archive_resource_state();

CREATE TRIGGER check_active_goal BEFORE INSERT OR UPDATE ON pgjobdb.jobs FOR EACH ROW EXECUTE FUNCTION pgjobdb._check_active_goal();

CREATE TRIGGER immutable_goal_id BEFORE UPDATE OF goal_id ON pgjobdb.job_facts FOR EACH ROW EXECUTE FUNCTION pgjobdb._immutable_goal_id();

CREATE TRIGGER immutable_goal_id BEFORE UPDATE OF goal_id ON pgjobdb.jobs FOR EACH ROW EXECUTE FUNCTION pgjobdb._immutable_goal_id();

CREATE TRIGGER immutable_goal_id BEFORE UPDATE OF goal_id ON pgjobdb.jobs_archive FOR EACH ROW EXECUTE FUNCTION pgjobdb._immutable_goal_id();

CREATE TRIGGER immutable_restart_source BEFORE UPDATE OF restart_source_job_id ON pgjobdb.job_facts FOR EACH ROW EXECUTE FUNCTION pgjobdb._immutable_restart_source();

CREATE TRIGGER immutable_retained_goal BEFORE UPDATE ON pgjobdb.job_facts FOR EACH ROW EXECUTE FUNCTION pgjobdb._immutable_retained_goal();

CREATE TRIGGER terminal_goals AFTER INSERT ON pgjobdb.jobs_archive FOR EACH ROW EXECUTE FUNCTION pgjobdb._terminal_goals();

ALTER TABLE ONLY pgjobdb.jobs_archive
    ADD CONSTRAINT archive_cell_owner FOREIGN KEY (tenant_id, job_id) REFERENCES pgjobdb.job_facts(tenant_id, job_id);

ALTER TABLE ONLY pgjobdb.cell_configuration
    ADD CONSTRAINT cell_configuration_tenant_id_cell_id_fkey FOREIGN KEY (tenant_id, cell_id) REFERENCES pgjobdb.cells(tenant_id, cell_id);

ALTER TABLE ONLY pgjobdb.cell_names
    ADD CONSTRAINT cell_names_tenant_id_cell_id_fkey FOREIGN KEY (tenant_id, cell_id) REFERENCES pgjobdb.cells(tenant_id, cell_id);

ALTER TABLE ONLY pgjobdb.cell_requests
    ADD CONSTRAINT cell_requests_tenant_id_cell_id_fkey FOREIGN KEY (tenant_id, cell_id) REFERENCES pgjobdb.cells(tenant_id, cell_id);

ALTER TABLE ONLY pgjobdb.dependency_targets
    ADD CONSTRAINT dependency_targets_tenant_id_job_id_wait_id_fkey FOREIGN KEY (tenant_id, job_id, wait_id) REFERENCES pgjobdb.dependency_waits(tenant_id, job_id, wait_id);

ALTER TABLE ONLY pgjobdb.job_client_state
    ADD CONSTRAINT job_client_state_tenant_id_job_id_fkey FOREIGN KEY (tenant_id, job_id) REFERENCES pgjobdb.job_facts(tenant_id, job_id) ON DELETE CASCADE;

ALTER TABLE ONLY pgjobdb.job_facts
    ADD CONSTRAINT job_facts_tenant_id_cell_id_fkey FOREIGN KEY (tenant_id, cell_id) REFERENCES pgjobdb.cells(tenant_id, cell_id);

ALTER TABLE ONLY pgjobdb.job_preparations
    ADD CONSTRAINT job_preparations_tenant_id_cell_id_fkey FOREIGN KEY (tenant_id, cell_id) REFERENCES pgjobdb.cells(tenant_id, cell_id);

ALTER TABLE ONLY pgjobdb.jobs
    ADD CONSTRAINT jobs_cell_owner FOREIGN KEY (tenant_id, job_id) REFERENCES pgjobdb.job_facts(tenant_id, job_id);

ALTER TABLE ONLY pgjobdb.resource_receipts
    ADD CONSTRAINT resource_receipts_tenant_id_job_id_fkey FOREIGN KEY (tenant_id, job_id) REFERENCES pgjobdb.job_facts(tenant_id, job_id) ON DELETE CASCADE;

ALTER TABLE ONLY pgjobdb.resource_sequences
    ADD CONSTRAINT resource_sequences_tenant_id_job_id_fkey FOREIGN KEY (tenant_id, job_id) REFERENCES pgjobdb.job_facts(tenant_id, job_id) ON DELETE CASCADE;

ALTER TABLE ONLY pgjobdb.job_facts
    ADD CONSTRAINT restart_source_fk FOREIGN KEY (tenant_id, restart_source_job_id) REFERENCES pgjobdb.job_facts(tenant_id, job_id);

ALTER TABLE ONLY pgjobdb.dependency_waits
    ADD CONSTRAINT wait_job_fk FOREIGN KEY (tenant_id, job_id) REFERENCES pgjobdb.job_facts(tenant_id, job_id);

INSERT INTO pgjobdb.installation (name, format_version) VALUES ('pgjobdb', 18);
INSERT INTO pgjobdb.resource_configuration VALUES (TRUE, 1, 5);
