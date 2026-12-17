-- One immutable AuthorizedTarget per tenant and version. Project the scope for
-- indexed lookup and SQL administration without maintaining two copies by hand.
CREATE TABLE target_registry (
    binding jsonb NOT NULL,
    tenant_id text GENERATED ALWAYS AS (binding->>'tenantId') STORED,
    target_ref text GENERATED ALWAYS AS (binding->>'targetRef') STORED,
    target_version integer GENERATED ALWAYS AS ((binding->>'targetVersion')::integer) STORED,
    application_ids jsonb GENERATED ALWAYS AS (binding->'applicationIds') STORED NOT NULL,
    worker_id text GENERATED ALWAYS AS (binding->>'workerId') STORED NOT NULL,
    job_type text GENERATED ALWAYS AS (binding->>'jobType') STORED NOT NULL,
    account_id text GENERATED ALWAYS AS (binding->>'accountId') STORED NOT NULL,
    region text GENERATED ALWAYS AS (binding->>'region') STORED NOT NULL,
    role_arn text GENERATED ALWAYS AS (binding->>'roleArn') STORED NOT NULL,
    external_id_ref text GENERATED ALWAYS AS (binding->>'externalIdRef') STORED,
    resource_arn text GENERATED ALWAYS AS (binding->>'resourceArn') STORED NOT NULL,
    configuration jsonb GENERATED ALWAYS AS (binding->'configuration') STORED NOT NULL,
    status text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DISABLED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, target_ref, target_version),
    CHECK (target_version > 0 AND length(target_ref) BETWEEN 1 AND 512),
    CHECK (tenant_id ~ '^[A-Za-z0-9_.-]{1,128}$' AND account_id ~ '^[0-9]{12}$'),
    CHECK (jsonb_typeof(application_ids) = 'array' AND jsonb_array_length(application_ids) > 0
           AND NOT jsonb_path_exists(application_ids, '$[*] ? (@.type() != "string" || @ == "")')),
    CHECK (binding ?& ARRAY['partition','routeVersion']
           AND binding - ARRAY['tenantId','applicationIds','targetRef','targetVersion','workerId',
                'routeVersion','jobType','partition','accountId','region','resourceArn','roleArn',
                'externalIdRef','configuration'] = '{}'::jsonb),
    CHECK (jsonb_typeof(configuration) = 'object'
           AND configuration - ARRAY['eventQueueArn','jobDefinitionArn','computeEnvironmentArn',
                'documentName','documentVersion','pluginName','template','invokeTimeoutSeconds',
                'evidenceTimeoutSeconds','resultFields'] = '{}'::jsonb
           AND NOT jsonb_path_exists(binding, '$.** ? (@.type() == "object").keyvalue() ? (@.key like_regex "^(aws[_-]?)?(access[_-]?key(id)?|secret[_-]?(access[_-]?)?key|session[_-]?token|credentials)$" flag "i")'))
);

CREATE INDEX target_registry_active_route ON target_registry (worker_id, job_type, tenant_id)
    WHERE status = 'ACTIVE';

CREATE FUNCTION guard_target_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' OR NEW.binding IS DISTINCT FROM OLD.binding
            OR NEW.created_at IS DISTINCT FROM OLD.created_at
            OR OLD.status <> 'ACTIVE' OR NEW.status <> 'DISABLED' THEN
        RAISE EXCEPTION 'Target versions are immutable. Disable or register a new version.';
    END IF;
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END $$;

CREATE TRIGGER target_version_immutable BEFORE UPDATE OR DELETE ON target_registry
    FOR EACH ROW EXECUTE FUNCTION guard_target_version();

CREATE FUNCTION guard_attempt_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.target_json IS DISTINCT FROM OLD.target_json THEN
        RAISE EXCEPTION 'Attempt snapshot is immutable';
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER attempt_snapshot_immutable BEFORE UPDATE OF target_json ON attempt_intent
    FOR EACH ROW EXECUTE FUNCTION guard_attempt_snapshot();

CREATE INDEX native_event_targets ON attempt_intent (id)
    WHERE target_json IS NOT NULL AND state IN ('DISPATCHING','SUBMITTED','RUNNING','UNKNOWN');
