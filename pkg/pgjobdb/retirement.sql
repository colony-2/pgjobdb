ALTER TABLE pgjobdb.jobs ALTER COLUMN goal_id DROP NOT NULL;
ALTER TABLE pgjobdb.jobs_archive ALTER COLUMN goal_id DROP NOT NULL;
ALTER TABLE pgjobdb.lease_events ALTER COLUMN goal_id DROP NOT NULL;
ALTER TABLE pgjobdb.job_facts ALTER COLUMN goal_id DROP NOT NULL;
ALTER TABLE pgjobdb.job_preparations ALTER COLUMN goal_id DROP NOT NULL;
ALTER TABLE pgjobdb.job_facts ADD COLUMN restart_source_job_id text;
ALTER TABLE pgjobdb.job_facts ADD CONSTRAINT restart_source_distinct CHECK (restart_source_job_id <> job_id);
ALTER TABLE pgjobdb.job_facts ADD CONSTRAINT restart_source_fk FOREIGN KEY (tenant_id,restart_source_job_id) REFERENCES pgjobdb.job_facts(tenant_id,job_id);
ALTER TABLE pgjobdb.dependency_targets ADD CONSTRAINT exact_dependency_target CHECK (target_kind='job');

CREATE FUNCTION pgjobdb._immutable_restart_source() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.restart_source_job_id IS DISTINCT FROM OLD.restart_source_job_id THEN
  RAISE EXCEPTION 'restart source is immutable' USING ERRCODE='JGM01';
 END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._check_active_goal() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pgjobdb.job_facts f WHERE f.tenant_id=NEW.tenant_id AND f.job_id=NEW.job_id AND f.goal_id IS NOT DISTINCT FROM NEW.goal_id AND f.record_kind='EXECUTION') THEN
  RAISE EXCEPTION 'active goal differs from retained identity' USING ERRCODE='JGM01';
 END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._evaluate_wait(p_outcome JSONB,p_now TIMESTAMPTZ) RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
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

CREATE OR REPLACE FUNCTION pgjobdb._save_wait(p_outcome JSONB) RETURNS VOID LANGUAGE plpgsql AS $$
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

CREATE OR REPLACE FUNCTION pgjobdb._settle_target(t TEXT,k TEXT,id TEXT) RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE w RECORD;
BEGIN
 IF k IS DISTINCT FROM 'job' THEN RAISE EXCEPTION 'legacy dependency target' USING ERRCODE='JGI01'; END IF;
 FOR w IN SELECT dw.outcome FROM pgjobdb.dependency_targets dt JOIN pgjobdb.dependency_waits dw USING(tenant_id,job_id,wait_id)
  WHERE dt.tenant_id=t AND dt.target_kind=k AND dt.target_id=id ORDER BY dw.job_id,dw.wait_id LOOP
  PERFORM pgjobdb._save_wait(pgjobdb._evaluate_wait(w.outcome,pgjobdb.scheduler_now()));
 END LOOP;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._check_goal_cycle(t TEXT,start_kind TEXT,start_id TEXT) RETURNS VOID LANGUAGE plpgsql AS $$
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

CREATE OR REPLACE FUNCTION pgjobdb._validate_dependencies(deps JSONB) RETURNS VOID LANGUAGE plpgsql AS $$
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

CREATE OR REPLACE FUNCTION pgjobdb._register_wait(t TEXT,j TEXT,req JSONB,submission BOOLEAN DEFAULT FALSE) RETURNS VOID LANGUAGE plpgsql AS $$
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

CREATE OR REPLACE FUNCTION pgjobdb._terminal_goals() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
 PERFORM pgjobdb._cancel_waits(NEW.tenant_id,NEW.job_id);
 PERFORM pgjobdb._settle_target(NEW.tenant_id,'job',NEW.job_id);
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION pgjobdb._record_lease_event(
 p_job pgjobdb.jobs, p_time TIMESTAMPTZ, p_source TEXT,
 p_previous_id TEXT, p_previous_expiry TIMESTAMPTZ
) RETURNS VOID LANGUAGE plpgsql AS $$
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

CREATE FUNCTION pgjobdb._exact_preparation_descriptor(descriptor text) RETURNS text LANGUAGE plpgsql IMMUTABLE AS $$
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
END $$;


CREATE OR REPLACE FUNCTION pgjobdb.prepare_job(t TEXT,j TEXT,r TEXT,prior TEXT,sharing BOOLEAN,descr TEXT,deps JSONB,requested_cell TEXT,requested_repo TEXT,target_id TEXT,target_name TEXT,target_repo TEXT,parent_id TEXT,selected TEXT DEFAULT NULL) RETURNS JSONB LANGUAGE plpgsql AS $$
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

CREATE OR REPLACE FUNCTION pgjobdb.submit_native_job(
    p_tenant_id TEXT,
    p_job_id TEXT,
    p_worker_id TEXT,
    p_job_type TEXT,
    p_run_policy JSONB,
    p_app_metadata JSONB,
    p_schema_hash TEXT,
    p_parent_job_id TEXT,
    p_wait_for TEXT[],
    p_available_at TIMESTAMPTZ,
    p_expires_at TIMESTAMPTZ,
    p_client_mode TEXT,
    p_client_value JSON,
    p_goal_id TEXT, p_share_goal BOOLEAN, p_dependencies JSONB, p_cell JSONB, p_selected_goal_id TEXT DEFAULT NULL, p_append_key TEXT DEFAULT NULL, p_append_gen BIGINT DEFAULT NULL
)
RETURNS TABLE(job_id TEXT, created BOOLEAN)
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

CREATE OR REPLACE FUNCTION pgjobdb.list_native_jobs(
    p_tenant_ids TEXT[],
    p_statuses TEXT[],
    p_stores TEXT[],
    p_job_types TEXT[],
    p_task_selectors JSONB,
    p_job_keys JSONB,
    p_parent_job_ids TEXT[],
    p_root_only BOOLEAN,
    p_metadata_predicates JSONB,
    p_created_after TIMESTAMPTZ,
    p_created_before TIMESTAMPTZ,
    p_before_created_at TIMESTAMPTZ,
    p_before_tenant_id TEXT,
    p_before_job_id TEXT,
    p_limit INTEGER,
    p_available_routes JSONB,
    p_now TIMESTAMPTZ,
    p_include_hidden BOOLEAN, p_goal_ids TEXT[], p_cell_ids TEXT[], p_append_keys TEXT[] DEFAULT NULL
)
RETURNS TABLE(job_details JSONB,client_payload JSON,client_payload_revision BIGINT,initial_payload_digest TEXT)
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

DROP FUNCTION pgjobdb.fail_goal(text,text,text);
DROP FUNCTION pgjobdb._resolve_goal(text,text,text);
DROP FUNCTION pgjobdb._validate_selected_goal(text,text,text,text);
DROP FUNCTION pgjobdb._goal_members(text,text);
DROP FUNCTION pgjobdb.goal_info(text,text);
DROP VIEW pgjobdb.retained_goal_projection;
DROP INDEX pgjobdb.facts_open_cell_idx;
DROP INDEX pgjobdb.facts_goal_created_idx;
DROP INDEX pgjobdb.facts_goal_closed_idx;
DROP INDEX pgjobdb.lease_events_goal_idx;

DO $$
DECLARE signature regprocedure;
BEGIN
 FOR signature IN SELECT oid::regprocedure FROM pg_proc
 WHERE pronamespace='pgjobdb'::regnamespace AND proname IN
 ('_check_schedule_cell','upsert_schedule','mutate_schedule','pause_schedule','resume_schedule','archive_schedule','get_schedule','list_schedules','list_native_schedule_runs','fire_due_schedules','claim_due_schedules','materialize_schedule','backfill_schedule')
 LOOP EXECUTE format('DROP FUNCTION %s',signature); END LOOP;
END $$;
