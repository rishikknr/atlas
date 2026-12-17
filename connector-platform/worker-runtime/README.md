# Worker runtime

The Spring Boot runtime is embedded in each worker. The local starter commits command intake and deduplication before acknowledging Kafka. It retains dispatch intent, uses expiring database leases and fences, and atomically records observations in a durable, sequenced outbox. Ambiguous submission is preserved as UNKNOWN. It is never automatically submitted again.

Set the `local-simulator` Spring profile, `ATLAS_SIMULATOR_ENABLED=true`, the worker Kafka group and broker, and a worker-specific Spring datasource. See the [AWS operations guide](../../connectors/aws/docs/runbooks/README.md).

## PostgreSQL target registry

Each native worker uses its own PostgreSQL database. Flyway V4 creates `target_registry`. Its primary key is (tenant_id, target_ref, target_version). Register each tenant separately with an explicit applicationIds allowlist. One database can contain several target versions, accounts and regions. The worker only admits its own route, version and job type. The database holds one approved binding per row as JSONB with generated, queryable scope columns. The request supplies a reference and exact version. Each new command reads the committed row directly.

### Upgrade and administration

Pause intake and drain old workers before cutover. Apply the migrations through V4 using the migration owner. Import the approved targets into the correct worker database before starting consumption. V4 starts empty. Historical attempts keep their original snapshots. Legacy version fingerprints are checked on admission. Use the original binding for each version that already has history. A pending attempt whose registration is missing at dispatch fails closed.

Use a trusted administrative SQL session for the following operations. Restrict registration and disable permissions to operators. The runtime needs SELECT on the registry and PostgreSQL row-lock permission (e.g. UPDATE on updated_at alone) for FOR SHARE. The trigger only permits an ACTIVE to DISABLED transition. Keep DDL, DELETE and TRUNCATE privileges with the migration owner. The local Compose roles own their databases and are intended for tests.

Store the IAM role ARN and optionally the name of an environment variable as externalIdRef. AWS credentials come from the SDK provider chain and temporary STS sessions. Keep secret values outside the registry. The registered jobQueue or SSM instance is the resourceArn. The configuration holds approved adapter settings and the event source. The migration restricts binding and configuration keys. The native adapter validates the full scope and parameters before accepting work.

### Register and inspect

This synthetic Batch example uses the existing fixture values. Replace them with approved account, role, resource and queue values for a real registration. SQL updates take effect on commit. The Java provisioning method `TargetRegistry.register(AuthorizedTarget)` also runs route and adapter validation before inserting.

```sql
INSERT INTO target_registry (binding) VALUES ('{
  "tenantId":"finance", "applicationIds":["reconciliation"],
  "targetRef":"finance-batch", "targetVersion":1,
  "workerId":"aws-batch", "routeVersion":1, "jobType":"AWS_BATCH_JOB",
  "partition":"aws", "accountId":"111122223333", "region":"us-east-1",
  "roleArn":"arn:aws:iam::111122223333:role/atlas-batch",
  "resourceArn":"arn:aws:batch:us-east-1:111122223333:job-queue/finance",
  "configuration":{
    "jobDefinitionArn":"arn:aws:batch:us-east-1:111122223333:job-definition/report:1",
    "computeEnvironmentArn":"arn:aws:batch:us-east-1:111122223333:compute-environment/finance",
    "eventQueueArn":"arn:aws:sqs:us-east-1:111122223333:atlas-m3-batch-events-v1"
  }
}'::jsonb) RETURNING tenant_id, target_ref, target_version, status;

SELECT target_version, status, binding, created_at, updated_at
FROM target_registry WHERE tenant_id = 'finance' AND target_ref = 'finance-batch'
ORDER BY target_version;
```

To migrate an approved multi-target export, pass its document as a bound parameter to
`INSERT INTO target_registry(binding) SELECT value FROM jsonb_array_elements($1::jsonb->'targets')`.
Use the [SSM example](../../connectors/aws/workers/ec2-ssm/fixtures/registry.v1.json) for the instance ARN, document, fixed version, plugin, template and queue.

### Create a new version and revoke a version

For example, provision the approved revision 2 and matching EventBridge routing first. Register the new binding, then have the coordinator send targetVersion 2. Versions stay available independently until explicitly disabled.

```sql
INSERT INTO target_registry(binding)
SELECT jsonb_set(jsonb_set(binding, '{targetVersion}', '2'::jsonb),
                 '{configuration,jobDefinitionArn}',
                 '"arn:aws:batch:us-east-1:111122223333:job-definition/report:2"'::jsonb)
FROM target_registry
WHERE tenant_id = 'finance' AND target_ref = 'finance-batch' AND target_version = 1
RETURNING target_ref, target_version, status;

UPDATE target_registry SET status = 'DISABLED'
WHERE tenant_id = 'finance' AND target_ref = 'finance-batch'
  AND target_version = 1 AND status = 'ACTIVE'
RETURNING target_ref, target_version, updated_at;
```

### Consistency and recovery

* The listener validates the envelope and partition key. In one transaction the ledger deduplicates the event, locks the exact ACTIVE registration FOR SHARE, checks tenant, application, route, job type and parameters, and persists the intent, immutable target_json, token and first observation. Invalid commands go to command_quarantine. Database failures roll back and leave Kafka delivery pending.
* A dispatch claim loads the stored snapshot. The final dispatch transaction checks the exact version's ACTIVE status alongside cancellation, with a share lock to serialize against disable. If revocation wins, the worker emits SUBMISSION_REJECTED / FAILED with TARGET_REVOKED_OR_MISSING. Once dispatch authorization commits, the AWS call may proceed. Disabling a target does not cancel work already released to AWS. Explicit control requests also require active authorization.
* The adapter assumes the role from the snapshot. A newer version cannot redirect an accepted attempt. Use a new version for any change, including role rotation, application grants or reactivation. Triggers preserve historical bindings and snapshots.
* SQS discovery refreshes from in-flight snapshots every five seconds. Preserve the original queue routes and read permissions through completion. Multiple versions using the same queue require compatible receive permissions. Each event is matched by its source and saved receipt or correlation token. A disabled registration can still receive evidence for previously dispatched work.
* Inspect attempt_intent.target_json, native_id and state, native_event_inbox and observation_outbox to trace an execution. A lost submission receipt stays UNKNOWN. Automatic resubmission could duplicate a real job.

Run the [native conformance tests](../../connectors/aws/integration-tests/README.md) to exercise registration, restart and revocation.
