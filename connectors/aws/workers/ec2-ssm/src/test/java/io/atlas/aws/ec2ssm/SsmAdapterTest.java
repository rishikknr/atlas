package io.atlas.aws.ec2ssm;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.NativeAdapter.OutcomeKind;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.ssm.SsmClient;
import software.amazon.awssdk.services.ssm.model.*;
import static org.junit.jupiter.api.Assertions.*;

class SsmAdapterTest {
    private static final String NODE = "i-0123456789abcdef0";
    private final Fixture f = new Fixture();
    private final Fake client = new Fake();
    private final SsmAdapter adapter = new SsmAdapter((t, policy) -> client);
    SsmAdapterTest() throws Exception {}

    static class Fake implements SsmClient {
        String state = "InProgress";
        String plugin = "aws:runShellScript";
        String node = NODE;
        int code = -1;
        int sends, cancels;
        RuntimeException failure;
        @Override public String serviceName() { return "ssm"; }
        @Override public void close() {}
        @Override public SendCommandResponse sendCommand(SendCommandRequest r) {
            sends++;
            assertEquals(List.of(NODE), r.instanceIds());
            assertTrue(r.targets().isEmpty());
            assertEquals("AWS-RunShellScript", r.documentName());
            assertEquals("1", r.documentVersion());
            assertEquals(List.of("sleep 15"), r.parameters().get("commands"));
            if (failure != null) throw failure;
            return SendCommandResponse.builder().command(c -> c.commandId(Fixture.ID).comment(r.comment())
                    .documentName(r.documentName()).documentVersion(r.documentVersion()).instanceIds(node)).build();
        }
        @Override public GetCommandInvocationResponse getCommandInvocation(GetCommandInvocationRequest r) {
            assertEquals(Fixture.ID, r.commandId());
            assertEquals(NODE, r.instanceId());
            if (state == null) throw InvocationDoesNotExistException.builder().build();
            return GetCommandInvocationResponse.builder().commandId(Fixture.ID).instanceId(node)
                    .documentName("AWS-RunShellScript").documentVersion("1").pluginName(plugin)
                    .status(state).responseCode(code).standardOutputContent("private output")
                    .standardErrorContent("private error").build();
        }
        @Override public CancelCommandResponse cancelCommand(CancelCommandRequest r) {
            assertEquals(Fixture.ID, r.commandId());
            assertEquals(List.of(NODE), r.instanceIds());
            cancels++;
            return CancelCommandResponse.builder().build();
        }
    }

    @Test void onlyFixedDocumentAndNode() throws Exception {
        var result = adapter.submit(f.attempt(null));
        assertEquals(Disposition.ACKNOWLEDGED, result.disposition());
        assertNull(result.terminal());
        assertEquals(f.attempt(Fixture.ID).identity(), result.identity());
        var config = (ObjectNode) f.binding.path("configuration");
        for (var field : List.of("documentName", "documentVersion", "pluginName", "template")) {
            var original = config.get(field);
            config.put(field, "unregistered");
            assertThrows(IllegalArgumentException.class, () -> adapter.submit(f.attempt(null)));
            config.set(field, original);
        }
        for (var field : List.of("commands", "instanceIds", "documentName", "endpoint", "roleArn")) {
            assertThrows(IllegalArgumentException.class, () ->
                    adapter.parameters(f.target(), Fixture.JSON.createObjectNode().put(field, "unregistered")));
        }
        assertEquals(1, client.sends);
    }

    @Test void visibilityHasBoundedGracePeriod() throws Exception {
        var a = f.attempt(Fixture.ID);
        client.state = null;
        assertEquals(OutcomeKind.NO_CHANGE, adapter.reconcile(a).kind());
        var stale = new NativeAdapter.Attempt<>(a.command(), a.target(), a.parameters(), a.correlationToken(),
                a.dispatchedAt().minusSeconds(61), a.identity(), a.state());
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.reconcile(stale).kind());
        client.state = "InProgress";
        assertEquals(Status.RUNNING, adapter.reconcile(a).status());
    }

    @Test void validatesTerminalEvidenceWithoutCopyingOutput() throws Exception {
        var a = f.attempt(Fixture.ID);
        for (String state : List.of("Pending", "Delayed", "Cancelling")) {
            client.state = state;
            assertEquals(OutcomeKind.NO_CHANGE, adapter.reconcile(a).kind());
        }
        client.state = "Success";
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.reconcile(a).kind());
        client.code = 0;
        for (var entry : Map.of("Success", Status.SUCCEEDED, "Failed", Status.FAILED,
                "Cancelled", Status.CANCELLED, "TimedOut", Status.TIMED_OUT).entrySet()) {
            client.state = entry.getKey();
            var result = adapter.reconcile(a);
            assertEquals(entry.getValue(), result.status());
            assertEquals(0, result.evidence().facts().get("responseCode"));
            assertFalse(result.toString().contains("private"));
        }
        client.plugin = "other";
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.reconcile(a).kind());
    }

    @Test void controlIsScopedAndAcknowledgementIsNotTerminal() throws Exception {
        var a = f.attempt(Fixture.ID);
        assertEquals(OutcomeKind.NO_CHANGE, adapter.cancel(a).kind());
        client.state = "Success";
        client.code = 0;
        assertEquals(Status.SUCCEEDED, adapter.cancel(a).status());
        client.node = "i-aaaaaaaaaaaaaaaaa";
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.cancel(a).kind());
        assertEquals(Disposition.UNCERTAIN, adapter.submit(f.attempt(null)).disposition());
        assertEquals(1, client.cancels);
    }

    @Test void noBlindRetryOnLostSend() throws Exception {
        var a = f.attempt(null);
        client.failure = SdkClientException.create("lost");
        assertEquals(Disposition.UNCERTAIN, adapter.submit(a).disposition());
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.reconcile(a).kind());
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.cancel(a).kind());
        assertEquals(1, client.sends);
        assertEquals(0, client.cancels);
    }

    @Test void deniedSendIsRejected() throws Exception {
        client.failure = SsmException.builder().statusCode(403).awsErrorDetails(AwsErrorDetails.builder()
                .errorCode("AccessDeniedException").build()).build();
        assertEquals(Disposition.REJECTED, adapter.submit(f.attempt(null)).disposition());
    }

    private ObjectNode notification() throws Exception {
        var envelope = Fixture.JSON.createObjectNode();
        envelope.put("id", java.util.UUID.randomUUID().toString()).put("time", "2026-12-15T09:01:02Z")
                .put("account", f.target().accountId()).put("region", f.target().region())
                .put("source", "aws.ssm")
                .put("detail-type", "EC2 Command Invocation Status-change Notification");
        envelope.putObject("detail").put("command-id", Fixture.ID).put("instance-id", NODE)
                .put("document-name", "AWS-RunShellScript").put("status", "Success");
        return envelope;
    }

    @Test void requireReceiptAndCorrectEventScope() throws Exception {
        var attempt = f.attempt(Fixture.ID);
        var target = attempt.target();
        var event = notification();
        var binding = new io.atlas.platform.runtime.NativeEventLookup.Binding(
                attempt.command(), target, f.token, attempt.identity());
        var decoder = new SsmNativeConfiguration().eventDecoder(
                (t, id) -> java.util.Optional.of(binding).filter(x -> Fixture.ID.equals(id)), adapter);
        assertTrue(adapter.eventDriven());
        assertEquals(OutcomeKind.NO_CHANGE, adapter.observe(attempt).kind());
        assertThrows(IllegalArgumentException.class, () -> decoder.decode(target, event.deepCopy().put("source", "other")));
        assertThrows(IllegalArgumentException.class, () -> decoder.decode(target, event.deepCopy().put("region", "us-west-1")));
        var wrong = event.deepCopy();
        ((ObjectNode) wrong.get("detail")).put("instance-id", "other");
        assertThrows(IllegalArgumentException.class, () -> decoder.decode(target, wrong));
        var early = event.deepCopy();
        ((ObjectNode) early.get("detail")).put("command-id", "11111111-2222-3333-4444-555555555555");
        assertThrows(io.atlas.aws.events.EventBridgeDecoder.RetryDelivery.class, () -> decoder.decode(target, early));
        assertThrows(io.atlas.aws.events.EventBridgeDecoder.RetryDelivery.class, () -> decoder.decode(target, event));
        client.state = "Success";
        client.code = 0;
        var outcome = decoder.decode(target, event).outcome();
        assertEquals(Status.SUCCEEDED, outcome.status());
        assertEquals(event.path("id").textValue(), outcome.evidence().reference());
        assertEquals("AWS_SSM_EVENTBRIDGE", outcome.evidence().source());
        assertEquals(0, outcome.evidence().facts().get("responseCode"));
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "atlas.member3.runtime", matches = "true")
    void nativeProfilePersistsOneReceiptAcrossReplay() throws Exception {
        var route = io.atlas.platform.contracts.WorkerRoute.aws("ec2-ssm", "EC2_SSM_COMMAND");
        String broker = "127.0.0.1:39092";
        String schema = "event_test_" + f.token.replace("-", "");
        client.state = "Success";
        client.code = 0;
        f.command.put("eventId", java.util.UUID.randomUUID().toString());
        var app = new org.springframework.boot.builder.SpringApplicationBuilder(Ec2SsmWorker.class)
                .web(org.springframework.boot.WebApplicationType.NONE).profiles("native")
                .initializers(context -> ((org.springframework.context.support.GenericApplicationContext) context)
                        .registerBean("testAdapter", SsmAdapter.class, () -> adapter, def -> def.setPrimary(true)));
        try (var context = app.run("--spring.kafka.bootstrap-servers=" + broker,
                "--atlas.native.event-initial-delay-ms=3600000",
                "--spring.kafka.consumer.group-id=test-atlas-worker-aws-ec2-ssm-v1",
                "--spring.datasource.url=jdbc:postgresql://127.0.0.1:45432/atlas_ec2_ssm?currentSchema=" + schema,
                "--spring.datasource.username=atlas_ec2_ssm", "--spring.datasource.password=local_ec2_ssm",
                "--spring.flyway.schemas=" + schema, "--logging.level.org.apache.kafka=WARN");
             var atlas = new io.atlas.platform.testkit.MockAtlas(broker, List.of(route))) {
            assertSame(adapter, context.getBean(SsmAdapter.class));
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
            assertEquals(1, client.sends);
            var jdbc = context.getBean(org.springframework.jdbc.core.JdbcTemplate.class);
            assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM attempt_intent WHERE attempt_id = ? "
                    + "AND state = 'SUCCEEDED' AND native_id = ? AND native_identity_json IS NOT NULL",
                    Integer.class, f.token, Fixture.ID));
        }
    }
}
