# Member 3 · AWS worker handoff

The Batch and EC2 SSM changes are independent of each other. The isolation test exercises the existing simulator topology. All three branches use the shared code available on local main at 6cc53f5. Confirm the shared runtime version with Member 1 before final integration.

| Package | Review branch | Scope and result |
| --- | --- | --- |
| AWS-09 | feat/aws-09-batch-adapter | [Batch](../workers/batch/README.md) and [native checks](../workers/batch/evidence.md). EC2 only, revision 1, EventBridge. |
| AWS-10 | feat/aws-10-ec2-ssm-adapter | [SSM](../workers/ec2-ssm/README.md) and [native checks](../workers/ec2-ssm/evidence.md). One node, fixed document version and smoke template. |
| AWS-14 | Each worker branch | Live technical outcomes, allowed and denied status reads, simulated submit permissions and injected response loss. Production role tests remain open. |
| AWS-15 | feat/aws-15-worker-isolation | Real local Kafka, PostgreSQL and simulator workers. Native Glue validation awaits Member 2. Atlas and Snowflake need the coordinator, a target and agreed evidence rules. |
| AWS-16 | Each worker branch | Buildable local images, operating instructions and sample execution durations. Production throughput, quotas, alert thresholds, drain exercise and signed release digests remain open. |

## Local results on 2026-12-15

The Java 21 reactor passed all 16 modules with `mvn -B -ntp clean verify`. The opt-in tests below ran separately. Both worker fixture sets passed JSON Schema checks. Each adapter passed seven offline tests plus a Kafka/PostgreSQL native-profile test with a fake provider. The initial worker-specific live suites exercised real AWS separately from Kafka. Subsequent STS and notification tests used Kafka with live AWS.

The baseline WorkerSmokeTest passed. GlueBatchIsolationTest completed in 32.23 seconds in UTC. It paused Glue before sending requests, verified Batch completion during the pause, resumed and restarted Glue, replayed both requests and checked distinct routing and database permissions. During a six-request Batch burst, Kafka was paused until a terminal outbox entry was pending. After resume, the recorded event ID arrived unchanged. Each tracked attempt produced one ordered sequence with a stable identity. This is a recovery sample, not a throughput benchmark.

## Reproduce locally

Use the combined checkout for all gates. Run only on a dedicated Docker Desktop project with free local ports 39092, 45432, 38081 and 38082. The drill controls only project `atlas-member3`. The following commands run from the repository root in PowerShell. The temporary database commands are for a fresh Compose volume. The existing Compose file does not create an SSM database.

```powershell
$compose = @('compose','-p','atlas-member3','-f','connectors/aws/compose/compose.yaml')
docker @compose up -d --wait kafka postgres
docker @compose run --rm --no-deps --entrypoint /bin/bash topics -c 'sed s/\\r$// /atlas/init-topics.sh | bash'
docker @compose exec -T postgres psql -U atlas_local_admin -d postgres -v ON_ERROR_STOP=1 -c "CREATE USER atlas_ec2_ssm WITH PASSWORD 'local_ec2_ssm'" -c 'CREATE DATABASE atlas_ec2_ssm OWNER atlas_ec2_ssm' -c 'REVOKE CONNECT ON DATABASE atlas_ec2_ssm FROM PUBLIC'
docker @compose build glue batch
docker @compose up -d --no-deps --no-build glue batch
mvn -B -ntp -pl :atlas-aws-integration-tests -am '-Datlas.smoke=true' test
mvn -B -ntp -pl :atlas-aws-integration-tests -am '-Datlas.member3.isolation=true' '-Duser.timezone=UTC' test
mvn -B -ntp -pl :atlas-aws-batch,:atlas-aws-ec2-ssm -am '-Datlas.member3.runtime=true' '-Duser.timezone=UTC' verify
docker @compose down
```

The topic initialization step normalizes Windows line endings inside the container. UTC avoids a PostgreSQL driver failure on the Asia/Calcutta alias. The native-profile checks use a separate test schema, dedicated groups and synthetic registrations in PostgreSQL. They inject fake SDK clients and require no AWS keys. Use the worker READMEs for separately authorized cloud checks. If interrupted, unpause Kafka and Glue before rerunning. Preserve the database volume if needed for investigation.

## PostgreSQL registry verification on 2026-12-16

The native workers used Flyway V4 in separate local PostgreSQL databases. Each test registered its Sydney binding, sent a Kafka command, assumed the registered sandbox role and matched the terminal Kafka observation against the stored receipt and processed inbox row. Batch job `bec5572d` exited 0 with event `4fed6932`. SSM command `c3c73680` returned plugin code 0 with event `903d4e54`. Both reported SUBMITTING, SUBMITTED, RUNNING and SUCCEEDED. The [conformance suite](README.md) exercises additional accounts and regions with fake AWS calls.

## Live EventBridge verification

Both sandbox tests passed on 2026-12-15 using the shared STS path. See the [Batch record](../workers/batch/evidence.md) and [SSM record](../workers/ec2-ssm/evidence.md). The event changes use the shared runtime and both workers together on `codex/member3-integration`. The original review branches predate this change. Apply the [V4 PostgreSQL registry migration](../../../connector-platform/worker-runtime/README.md#postgresql-target-registry), import approved bindings before switching workers and publish a new version whenever `eventQueueArn` or another setting changes.

The Sydney sandbox has two enabled rules and encrypted queues. Each rule and its queue share the name `atlas-m3-batch-events-v1` or `atlas-m3-ec2-ssm-events-v1`. Queue policies restrict sending to the corresponding EventBridge rule and grant receive/delete to the matching worker role. The [setup script](setup-member3-events.ps1) creates a fresh sandbox pair and refuses existing names. Keep existing routes for later use. Raw queue messages expire after 24 hours. Keep a worker and its database available while jobs run.

To follow a run, filter Kafka observations by `attemptId` and sort by `observationSequence`. Look for the native execution ID on SUBMITTED. RUNNING and terminal observations carry the EventBridge event ID in `evidence.reference` when their source is AWS_BATCH_EVENTBRIDGE or AWS_SSM_EVENTBRIDGE.

| Worker | Kafka observation topic |
| --- | --- |
| Batch | `atlas.execution.observed.aws.batch.v1` |
| EC2 SSM | `atlas.execution.observed.aws.ec2-ssm.v1` |

Use an isolated local Kafka and PostgreSQL project with the topics and databases above. Stop competing consumers of the same AWS queues. Each invocation below launches one real job per worker and may incur charges. Supply the sandbox account, node and worker target-role ARNs as local variables. Use a fresh PowerShell process with the approved default profile and no overriding environment credentials.

```powershell
$env:AWS_PROFILE = 'default'
$env:ATLAS_SANDBOX_ACCOUNT = $account
$env:ATLAS_SANDBOX_NODE = $node
$env:ATLAS_E2E_BATCH_ROLE = $batchRoleArn
$env:ATLAS_E2E_SSM_ROLE = $ssmRoleArn
$env:ATLAS_EVENTBRIDGE_E2E = 'true'
try {
    mvn -B -ntp -T 2 -fae -pl :atlas-aws-batch,:atlas-aws-ec2-ssm -am '-Dtest=EventBridgeRoundTripTest' '-Dsurefire.failIfNoSpecifiedTests=false' '-Daws.profile=default' '-Duser.timezone=UTC' test
} finally {
    Remove-Item Env:ATLAS_EVENTBRIDGE_E2E
}
```

The tests check terminal Kafka evidence against a processed event ID, exact source queue and scoped identity in PostgreSQL. Inspect the original job and outbox before repeating a timed-out test. The simulator and legacy direct SDK diagnostics exercise different paths.

## Remaining integration decisions

* Member 1 and core should confirm the runtime revision, QUEUED and control acknowledgement representation, observation provenance and coordinator release checks. A missing receipt stays UNKNOWN even when a test-only observer can see completion.
* Both sandbox worker roles passed shared AssumeRole and scoped status-read allow/deny checks. Production trust and denied writes still require deployment validation. The EC2 instance profile used by Batch is separate from the worker role.
* Repeat the isolation test with Member 2's approved native Glue path. Run the mixed dependency chain only after the Snowflake target and evidence contract are ready. Production admission remains disabled for both workers.
