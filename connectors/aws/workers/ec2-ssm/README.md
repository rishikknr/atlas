# AWS-10 · EC2 Systems Manager Run Command

Member 3 owns `aws-ec2-ssm` and job type `EC2_SSM_COMMAND`. The [sandbox record](evidence.md) covers this mode in ap-southeast-2. Production routing remains disabled. Atlas owns admission, new attempts, business decisions and dependency release.

## Build and configure

Run from the repository root with Java 21 and Maven. Offline tests use fake SDK clients. The default build never submits to AWS unless a sandbox test flag was explicitly exported.

```sh
mvn -B -ntp -pl :atlas-aws-ec2-ssm -am verify
docker build -f connectors/aws/workers/ec2-ssm/Dockerfile -t atlas-aws-ec2-ssm:local .
```

The [v1 registry](fixtures/registry.v1.json) is synthetic. Register the approved binding in the [PostgreSQL registry](../../../../connector-platform/worker-runtime/README.md#postgresql-target-registry). Each target binds the tenant, allowed applications, immutable version, worker, account, region, resource ARN, role and [configuration](schemas/target-config.v1.schema.json). Change the target version whenever any binding changes. [Parameters](schemas/parameters.v1.schema.json) accept only an empty object. The [request](fixtures/request.v1.json) and [observation](fixtures/observation.v1.json) illustrate the envelope. Generate fresh IDs, UTC timestamps and submission deadlines for new authorized attempts.

| Setting | Required value |
| --- | --- |
| SPRING_PROFILES_ACTIVE | native |
| ATLAS_SIMULATOR_ENABLED | false |
| ATLAS_KAFKA_BOOTSTRAP_SERVERS | Authenticated broker endpoints with TLS and worker-specific ACLs |
| ATLAS_KAFKA_GROUP_ID | Environment prefix followed by atlas-worker-aws-ec2-ssm-v1 |
| Command and control | atlas.execution.command.aws.ec2-ssm.v1 |
| Observation | atlas.execution.observed.aws.ec2-ssm.v1 |
| SPRING_DATASOURCE_URL, SPRING_DATASOURCE_USERNAME, SPRING_DATASOURCE_PASSWORD | Dedicated PostgreSQL database and principal, e.g. atlas_ec2_ssm, provisioned through external secrets |

Start the packaged worker with `java -jar connectors/aws/workers/ec2-ssm/target/atlas-aws-ec2-ssm-0.1.0-SNAPSHOT.jar`. The shared runtime persists the intent, token and resolved snapshot before dispatch, then persists identity and evidence with the observation outbox. Use `tenantId:jobRunId` for partitioning. Apply shared Flyway migrations V1 through V4 to a dedicated database. V4 stores registered targets and protects historical snapshots.

## Native execution and controls

The registered resource is one EC2 instance ARN. The adapter submits AWS-RunShellScript version 1 with the only compiled template, sleep-15. It sends a fixed 15-second sleep with a 60-second execution timeout. This smoke template performs no business processing. New workloads require a reviewed document or fixed template and a new registered target version. The node must be online in Systems Manager with a functioning SSM Agent and access to its regional service endpoints.

SendCommand returns a receipt. [GetCommandInvocation](https://docs.aws.amazon.com/systems-manager/latest/APIReference/API_GetCommandInvocation.html) must match command ID, node, document, version and the single aws:runShellScript plugin. The worker consumes [individual invocation notifications](https://docs.aws.amazon.com/systems-manager/latest/userguide/monitoring-systems-manager-event-examples.html) from EventBridge. Progress comes directly from the event. A terminal event triggers one GetCommandInvocation call per delivery to verify the plugin and code. A transient visibility failure defers the event to SQS for bounded redelivery. Standard output, standard error and provider messages are excluded.

| Plugin status | Observation |
| --- | --- |
| Pending, Delayed, Cancelling | Wait without claiming execution or completion |
| InProgress | RUNNING |
| Success | SUCCEEDED only with response code 0 |
| Failed, TimedOut, Cancelled | FAILED, TIMED_OUT, CANCELLED respectively |

An absent code or -1 is unavailable as exit evidence. [CancelCommand](https://docs.aws.amazon.com/systems-manager/latest/APIReference/API_CancelCommand.html) targets the exact command and singleton instance only after a scoped read. Wait for the invocation event confirming the actual result. A control received before visibility can return unavailable and needs a new authorized control after verification.

Restrict ssm:SendCommand to the exact instance ARN and regional AWS-owned document ARN with an empty account field. The [SSM authorization table](https://docs.aws.amazon.com/service-authorization/latest/reference/list_ssm.html) lists no per-resource ARN for GetCommandInvocation or CancelCommand. These sessions restrict region and action. Use a dedicated role, an isolated account boundary and adapter identity checks. The document version and fixed template are enforced by code. IAM access to AWS-RunShellScript alone does not constrain the command text.

## Event routing

Register a new target version with `configuration.eventQueueArn` set to the dedicated **atlas-m3-ec2-ssm-events-v1** SQS ARN. Use one queue per binding. The sandbox route is provisioned. See the [event test instructions](../../integration-tests/member-3.md) for the retained resources and verification commands.

AWS publishes individual invocation status changes through EventBridge. The shared SQS consumer waits for messages using ReceiveMessage. The worker checks service, event type, account, region, target and the persisted native ID. It records normalized evidence in native_event_inbox before acknowledging SQS. The durable outbox publishes it to Kafka with source `AWS_SSM_EVENTBRIDGE` and the AWS event ID as reference.

After 30 minutes without evidence the worker reports UNKNOWN. Late matched events can still resolve the attempt. Use an authorized RECONCILE command if a notification is missing. No scheduled provider status checks run. Inspect native_event_quarantine for mismatched messages and expired delivery retries. Ensure the worker can reach SQS over HTTPS and assume the registered role with sqs:ReceiveMessage and sqs:DeleteMessage on its own queue. Monitor queue age and EventBridge delivery failures.

## IAM and recovery

The production client uses the shared AwsTargetClients STS path. Trust only the assigned worker principal with sts:AssumeRole to the registered role, and configure its external ID reference where required. Keep credentials out of Kafka, snapshots and logs. Allow outbound HTTPS to the regional AWS service and STS. The SDK uses a shared eight-connection pool, a nine-second call bound and one transport attempt. Only explicit controls can initiate a status read outside event handling.

Definite preflight or recognized authorization failures reject submission. A missing or inconsistent receipt, lost response or backend failure after dispatch stays UNKNOWN. Keep the original attempt, token and idempotency key. Reconcile only the scoped identity already persisted. No name or comment search can prove uniqueness. With no ID, hold for Atlas and operator investigation. No automatic resend is supported. A successful control returns NO_CHANGE until a subsequent authoritative observation. The current ledger renders this as CANCEL_NO_CHANGE.

## Sandbox checks and rollback

Use [sandbox.ps1](scripts/sandbox.ps1) from PowerShell in this checkout. Supply the approved account and node outside source control. The script verifies the default-profile caller through STS in the test and never edits IAM. RUN and LOSS create billable sandbox work.

```powershell
$script = './connectors/aws/workers/ec2-ssm/scripts/sandbox.ps1'
& $script -Mode RUN -Account $account -Node $node
& $script -Mode READ_IAM -Account $account -Node $node -ReadId $completedNativeId
& $script -Mode LOSS -Account $account -Node $node
```

The standalone SDK diagnostics use direct status reads outside the worker. RUN covers normal execution and cancellation. READ_IAM uses two 15-minute restricted STS sessions for the same existing status read. LOSS injects a lost response after one real submission. A separate observer retains the ID strictly for verifying the outcome. Restrict access to local test logs containing operational IDs. Never blindly repeat an interrupted suite. Check only the IDs from that run, cancel outstanding test work through an authorized control and verify terminal status. No infrastructure is created by the test suite.

Before admission check /actuator/health/readiness, Flyway, broker ACLs, role scope and a canary. Monitor /actuator/metrics, Kafka lag, UNKNOWN age and pending outbox age. On errors stop new admission, drain, preserve the database and group, and roll back to a compatible image digest. Reconcile existing work before resuming. See the [shared runbook](../../docs/runbooks/README.md).
