package io.atlas.aws.batch;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.NativeAdapter.OutcomeKind;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import java.util.List;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.batch.BatchClient;
import software.amazon.awssdk.services.batch.model.*;
import static org.junit.jupiter.api.Assertions.*;

class BatchAdapterTest {
    private final Fixture f = new Fixture();
    private final String queue = f.target().resourceArn();
    private final String env = f.target().configuration().path("computeEnvironmentArn").asText();
    private final String definition = f.target().configuration().path("jobDefinitionArn").asText();
    private final String arn = queue.split("job-queue/")[0] + "job/" + Fixture.ID;
    private final Fake client = new Fake();
    private final BatchAdapter adapter = new BatchAdapter((t, policy) -> client);
    BatchAdapterTest() throws Exception {}

    class Fake implements BatchClient {
        String type = "EC2";
        String state = "SUBMITTED";
        String jobName = "atlas-" + f.token;
        String observedDefinition = definition;
        String reason = "do not log this provider output";
        int submissions, cancels, terminations;
        RuntimeException failure;
        @Override public String serviceName() { return "batch"; }
        @Override public void close() {}

        @Override public DescribeJobQueuesResponse describeJobQueues(DescribeJobQueuesRequest r) {
            assertEquals(List.of(queue), r.jobQueues());
            var order = ComputeEnvironmentOrder.builder().computeEnvironment(env).order(1).build();
            return DescribeJobQueuesResponse.builder().jobQueues(JobQueueDetail.builder().jobQueueArn(queue)
                    .state("ENABLED").status("VALID").computeEnvironmentOrder(order).build()).build();
        }
        @Override public DescribeComputeEnvironmentsResponse describeComputeEnvironments(DescribeComputeEnvironmentsRequest r) {
            assertEquals(List.of(env), r.computeEnvironments());
            return DescribeComputeEnvironmentsResponse.builder().computeEnvironments(ComputeEnvironmentDetail.builder()
                    .computeEnvironmentArn(env).state("ENABLED").status("VALID")
                    .computeResources(c -> c.type(type)).build()).build();
        }
        @Override public SubmitJobResponse submitJob(SubmitJobRequest r) {
            submissions++;
            jobName = r.jobName();
            assertEquals(queue, r.jobQueue());
            assertEquals(definition, r.jobDefinition());
            assertNull(r.containerOverrides());
            assertNull(r.retryStrategy());
            if (failure != null) throw failure;
            return SubmitJobResponse.builder().jobArn(arn).jobId(Fixture.ID).jobName(r.jobName()).build();
        }
        @Override public DescribeJobsResponse describeJobs(DescribeJobsRequest r) {
            assertEquals(List.of(Fixture.ID), r.jobs());
            if (state == null) return DescribeJobsResponse.builder().build();
            return DescribeJobsResponse.builder().jobs(JobDetail.builder().jobId(Fixture.ID).jobArn(arn)
                    .jobName(jobName).jobQueue(queue).jobDefinition(observedDefinition)
                    .status(state).statusReason(reason).retryStrategy(retry -> retry.attempts(2))
                    .attempts(AttemptDetail.builder().container(c -> c.exitCode(42)).build(),
                            AttemptDetail.builder().container(c -> c.exitCode(0)).build()).build()).build();
        }
        @Override public CancelJobResponse cancelJob(CancelJobRequest r) {
            assertEquals(Fixture.ID, r.jobId());
            cancels++;
            reason = r.reason();
            return CancelJobResponse.builder().build();
        }
        @Override public TerminateJobResponse terminateJob(TerminateJobRequest r) {
            assertEquals(Fixture.ID, r.jobId());
            terminations++;
            reason = r.reason();
            return TerminateJobResponse.builder().build();
        }
    }

    @Test void pinsQueueRevisionAndEc2() throws Exception {
        var receipt = adapter.submit(f.attempt(null));
        assertEquals(Disposition.ACKNOWLEDGED, receipt.disposition());
        assertNull(receipt.terminal());
        assertEquals(f.attempt(Fixture.ID).identity(), receipt.identity());
        client.type = "FARGATE";
        assertEquals(Disposition.REJECTED, adapter.submit(f.attempt(null)).disposition());
        assertEquals(1, client.submissions);
        ((ObjectNode) f.binding.path("configuration")).put("jobDefinitionArn", definition.replace(":1", ":latest"));
        assertThrows(IllegalArgumentException.class, () -> adapter.validateTarget(f.target()));
        assertThrows(IllegalArgumentException.class, () ->
                adapter.parameters(f.target(), Fixture.JSON.createObjectNode().put("command", "bad")));
    }

    @Test void mapsAttemptsAndNeverLeaksProviderText() throws Exception {
        var a = f.attempt(Fixture.ID);
        for (String state : List.of("SUBMITTED", "PENDING", "RUNNABLE", "STARTING")) {
            client.state = state;
            assertEquals(OutcomeKind.NO_CHANGE, adapter.reconcile(a).kind());
        }
        client.state = "RUNNING";
        assertEquals(Status.RUNNING, adapter.reconcile(a).status());
        client.state = "SUCCEEDED";
        var terminal = adapter.reconcile(a);
        assertEquals(Status.SUCCEEDED, terminal.status());
        assertEquals(a.identity(), terminal.identity());
        assertEquals(2, terminal.evidence().facts().get("nativeAttempts"));
        assertEquals(42, terminal.evidence().facts().get("exit1"));
        assertEquals(0, terminal.evidence().facts().get("exit2"));
        client.state = "FAILED";
        assertEquals(Status.FAILED, adapter.reconcile(a).status());
        assertFalse(adapter.reconcile(a).toString().contains(client.reason));
    }

    @Test void controlsRespectStateAndWaitForEvidence() throws Exception {
        var a = f.attempt(Fixture.ID);
        for (var state : List.of("SUBMITTED", "PENDING", "RUNNABLE", "STARTING", "RUNNING")) {
            client.state = state;
            assertEquals(OutcomeKind.NO_CHANGE, adapter.cancel(a).kind());
        }
        client.state = "FAILED";
        assertEquals(Status.CANCELLED, adapter.reconcile(a).status());
        client.state = "SUCCEEDED";
        assertEquals(Status.SUCCEEDED, adapter.cancel(a).status());
        assertEquals(3, client.cancels);
        assertEquals(2, client.terminations);
    }

    @Test void missingOrMismatchedEvidenceNeverAuthorizesControl() throws Exception {
        var a = f.attempt(Fixture.ID);
        client.observedDefinition = definition + "1";
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.cancel(a).kind());
        assertEquals(0, client.cancels);
        client.state = null;
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.reconcile(a).kind());
    }

    @Test void lostSubmissionStaysPinned() throws Exception {
        client.failure = SdkClientException.create("socket closed");
        var a = f.attempt(null);
        assertEquals(Disposition.UNCERTAIN, adapter.submit(a).disposition());
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.reconcile(a).kind());
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.cancel(a).kind());
        assertEquals(1, client.submissions);
    }

    @Test void denialIsDefinitiveButServerErrorIsAmbiguous() throws Exception {
        client.failure = BatchException.builder().statusCode(403).awsErrorDetails(AwsErrorDetails.builder()
                .errorCode("AccessDeniedException").build()).build();
        assertEquals(Disposition.REJECTED, adapter.submit(f.attempt(null)).disposition());
        client.failure = BatchException.builder().statusCode(503).build();
        assertEquals(Disposition.UNCERTAIN, adapter.submit(f.attempt(null)).disposition());
    }

    private ObjectNode notification() throws Exception {
        var envelope = Fixture.JSON.createObjectNode();
        envelope.put("id", java.util.UUID.randomUUID().toString()).put("time", "2026-12-15T09:01:02Z")
                .put("account", f.target().accountId()).put("region", f.target().region())
                .put("source", "aws.batch")
                .put("detail-type", "Batch Job State Change");
        envelope.putObject("detail").put("jobId", Fixture.ID).put("jobArn", arn)
                .put("jobQueue", queue).put("jobDefinition", definition).put("jobName", client.jobName)
                .put("status", "SUCCEEDED").putObject("container").put("exitCode", 0);
        return envelope;
    }

    @Test void requireReceiptAndCorrectEventScope() throws Exception {
        var attempt = f.attempt(Fixture.ID);
        var target = attempt.target();
        var event = notification();
        var binding = new io.atlas.platform.runtime.NativeEventLookup.Binding(
                attempt.command(), target, f.token, attempt.identity());
        var decoder = new BatchNativeConfiguration().eventDecoder(
                (t, id) -> java.util.Optional.of(binding).filter(x -> Fixture.ID.equals(id)), adapter);
        assertTrue(adapter.eventDriven());
        assertEquals(OutcomeKind.NO_CHANGE, adapter.observe(attempt).kind());
        assertThrows(IllegalArgumentException.class, () -> decoder.decode(target, event.deepCopy().put("source", "other")));
        assertThrows(IllegalArgumentException.class, () -> decoder.decode(target, event.deepCopy().put("region", "us-west-1")));
        var wrong = event.deepCopy();
        ((ObjectNode) wrong.get("detail")).put("jobDefinition", "other");
        assertThrows(IllegalArgumentException.class, () -> decoder.decode(target, wrong));
        var early = event.deepCopy();
        ((ObjectNode) early.get("detail")).put("jobId", "11111111-2222-3333-4444-555555555555")
                .put("jobArn", arn.replace(Fixture.ID, "11111111-2222-3333-4444-555555555555"));
        assertThrows(io.atlas.aws.events.EventBridgeDecoder.RetryDelivery.class, () -> decoder.decode(target, early));
        client.state = null; // A DescribeJobs call could not supply this result.
        var outcome = decoder.decode(target, event).outcome();
        assertEquals(Status.SUCCEEDED, outcome.status());
        assertEquals(event.path("id").textValue(), outcome.evidence().reference());
        assertEquals("AWS_BATCH_EVENTBRIDGE", outcome.evidence().source());
        assertEquals(0, outcome.evidence().facts().get("exitCode"));
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "atlas.member3.runtime", matches = "true")
    void nativeProfilePersistsOneReceiptAcrossReplay() throws Exception {
        var route = io.atlas.platform.contracts.WorkerRoute.aws("batch", "AWS_BATCH_JOB");
        String broker = "127.0.0.1:39092";
        String schema = "event_test_" + f.token.replace("-", "");
        client.state = "SUCCEEDED";
        f.command.put("eventId", java.util.UUID.randomUUID().toString());
        var app = new org.springframework.boot.builder.SpringApplicationBuilder(BatchWorker.class)
                .web(org.springframework.boot.WebApplicationType.NONE).profiles("native")
                .initializers(context -> ((org.springframework.context.support.GenericApplicationContext) context)
                        .registerBean("testAdapter", BatchAdapter.class, () -> adapter, def -> def.setPrimary(true)));
        try (var context = app.run("--spring.kafka.bootstrap-servers=" + broker,
                "--atlas.native.event-initial-delay-ms=3600000",
                "--spring.kafka.consumer.group-id=test-atlas-worker-aws-batch-v1",
                "--spring.datasource.url=jdbc:postgresql://127.0.0.1:45432/atlas_batch?currentSchema=" + schema,
                "--spring.datasource.username=atlas_batch", "--spring.datasource.password=local_batch",
                "--spring.flyway.schemas=" + schema, "--logging.level.org.apache.kafka=WARN");
             var atlas = new io.atlas.platform.testkit.MockAtlas(broker, List.of(route))) {
            assertSame(adapter, context.getBean(BatchAdapter.class));
            context.getBean(io.atlas.platform.runtime.TargetRegistry.class).register(f.target());
            atlas.send(route, f.command);
            atlas.send(route, f.command);
            atlas.send(route, f.command.deepCopy().put("eventId", java.util.UUID.randomUUID().toString()));
            var seen = new java.util.LinkedHashMap<String, String>();
            var deadline = java.time.Instant.now().plusSeconds(45);
            while (seen.size() < 3 && java.time.Instant.now().isBefore(deadline)) {
                for (var record : atlas.poll(java.time.Duration.ofMillis(300))) {
                    var event = record.observation();
                    if (!f.token.equals(event.attemptId())) continue;
                    assertEquals(route.workerId(), event.workerId());
                    assertEquals("finance:" + f.token, record.key());
                    if (event.observationSequence() > 1) {
                        assertEquals(f.attempt(Fixture.ID).identity(), event.nativeIdentity());
                    }
                    if (seen.putIfAbsent(event.eventId(), event.executionStatus()) == null
                            && "SUBMITTED".equals(event.executionStatus())) {
                        var decoder = context.getBean(io.atlas.aws.events.EventBridgeDecoder.class);
                        var ingress = context.getBean(io.atlas.platform.runtime.NativeEventIngress.class);
                        var target = f.target();
                        var notification = decoder.decode(target, notification());
                        String source = decoder.source(target).orElseThrow();
                        assertEquals(io.atlas.platform.runtime.NativeEventIngress.Decision.STAGED,
                                ingress.accept(target, source, notification));
                        assertEquals(io.atlas.platform.runtime.NativeEventIngress.Decision.DUPLICATE,
                                ingress.accept(target, source, notification));
                    }
                }
            }
            assertEquals(List.of("SUBMITTING", "SUBMITTED", "SUCCEEDED"), List.copyOf(seen.values()));
            assertEquals(1, client.submissions);
            var jdbc = context.getBean(org.springframework.jdbc.core.JdbcTemplate.class);
            assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM attempt_intent WHERE attempt_id = ? "
                    + "AND state = 'SUCCEEDED' AND native_id = ? AND native_identity_json IS NOT NULL",
                    Integer.class, f.token, Fixture.ID));
        }
    }
}
