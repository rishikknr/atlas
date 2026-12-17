# AWS worker integration tests

Start the [local Compose stack](../compose), then run `./connectors/aws/integration-tests/run-smoke.sh` from the repo root. The smoke suite uses two Kafka topics and two PostgreSQL-backed workers. It checks duplicate delivery, independent native identities and observation streams, early cancellation and unknown submission.

Full mixed-technology acceptance needs the Atlas coordinator and Snowflake worker. Run the [mixed chain scenario](mixed-technology.md) after those paths are available.

## PostgreSQL registry conformance

With the local Kafka topics and worker databases initialized, run the following from the repository root. Use isolated Compose services and Java 21. The conformance suite uses the Lambda worker databases with fake native adapters.

```powershell
mvn -B -ntp -pl :atlas-aws-integration-tests -am '-Datlas.native.conformance=true' '-Duser.timezone=UTC' test
```

The tests admit work with scheduled dispatch paused, insert a new account and region under version 2, revoke a pending version, restart the worker and verify the original version and one submission per accepted attempt. They also cover unknown, unauthorized, disabled and mismatched targets, duplicate Kafka deliveries, snapshot protection, ambiguous submissions and event recovery. See the [Batch and SSM tests](member-3.md) for native worker checks and opt-in AWS executions. The live tests register their exact sandbox versions in PostgreSQL before publishing. Use an isolated database and dedicated queues.
