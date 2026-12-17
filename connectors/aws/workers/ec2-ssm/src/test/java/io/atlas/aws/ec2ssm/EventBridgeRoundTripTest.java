package io.atlas.aws.ec2ssm;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.ScopedNativeIdentity;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.testkit.MockAtlas;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.jdbc.core.JdbcTemplate;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "ATLAS_EVENTBRIDGE_E2E", matches = "true")
class EventBridgeRoundTripTest {
    @Test void receiveAwsNotificationThroughTheNativeWorker() throws Exception {
        String account = System.getenv("ATLAS_SANDBOX_ACCOUNT");
        assertTrue(account != null && account.matches("[0-9]{12}"));
        String role = System.getenv("ATLAS_E2E_SSM_ROLE");
        assertTrue(role != null && role.startsWith("arn:aws:iam::" + account + ":role/"));
        String region = "ap-southeast-2";
        try (var sts = StsClient.builder().region(Region.AP_SOUTHEAST_2).build()) {
            assertEquals("arn:aws:iam::" + account + ":user/local_cli", sts.getCallerIdentity().arn());
        }
        var f = new Fixture();
        var config = (ObjectNode) f.binding.path("configuration");
        String queue = "arn:aws:sqs:" + region + ":" + account + ":atlas-m3-ec2-ssm-events-v1";
        config.put("eventQueueArn", queue);
        String node = System.getenv("ATLAS_SANDBOX_NODE");
        assertTrue(node != null && node.matches("i-[a-f0-9]{17}"));
        String resource = "arn:aws:ec2:" + region + ":" + account + ":instance/" + node;
        f.binding.put("accountId", account).put("region", region).put("resourceArn", resource)
                .put("roleArn", role).put("targetRef", "sandbox-ec2-ssm-events");
        f.command.put("targetRef", "sandbox-ec2-ssm-events").put("eventId", UUID.randomUUID().toString());
        var route = WorkerRoute.aws("ec2-ssm", "EC2_SSM_COMMAND");
        String broker = "127.0.0.1:39092";
        var app = new SpringApplicationBuilder(Ec2SsmWorker.class)
                .web(WebApplicationType.NONE).profiles("native");
        try (var context = app.run("--spring.kafka.bootstrap-servers=" + broker,
                "--spring.kafka.consumer.group-id=events-e2e-atlas-worker-aws-ec2-ssm-v1",
                "--spring.datasource.url=jdbc:postgresql://127.0.0.1:45432/atlas_ec2_ssm",
                "--spring.datasource.username=atlas_ec2_ssm", "--spring.datasource.password=local_ec2_ssm",
                "--logging.level.org.apache.kafka=WARN");
             var atlas = new MockAtlas(broker, List.of(route))) {
            var jdbc = context.getBean(JdbcTemplate.class);
            context.getBean(io.atlas.platform.runtime.TargetRegistry.class).register(f.target());
            atlas.send(route, f.command);
            var deadline = Instant.now().plusSeconds(240);
            ScopedNativeIdentity receipt = null;
            ExecutionObservation terminal = null;
            while (terminal == null && Instant.now().isBefore(deadline)) {
                for (var record : atlas.poll(Duration.ofMillis(500))) {
                    var event = record.observation();
                    if (!f.token.equals(event.attemptId())) continue;
                    assertEquals(route.observationTopic(), record.topic());
                    assertEquals(route.workerId(), event.workerId());
                    assertEquals("finance:" + f.token, record.key());
                    System.out.printf("AWS_EVENT SSM %d %s %s %s %s %s%n", event.observationSequence(),
                            event.executionStatus(), event.nativeExecutionId(), event.evidence().source(),
                            event.evidence().reference(), event.evidence().facts());
                    assertNotEquals("SUBMISSION_REJECTED", event.observationKind());
                    if ("SUBMISSION_ACKNOWLEDGED".equals(event.observationKind())) receipt = event.nativeIdentity();
                    if ("NATIVE_TERMINAL".equals(event.observationKind())) terminal = event;
                }
            }
            assertNotNull(receipt);
            assertNotNull(terminal, "Missing terminal EventBridge observation");
            assertEquals("SUCCEEDED", terminal.executionStatus());
            assertEquals(receipt, terminal.nativeIdentity());
            assertTrue(f.target().contains(receipt));
            assertEquals("AWS_SSM_EVENTBRIDGE", terminal.evidence().source());
            assertEquals(0, ((Number) terminal.evidence().facts().get("responseCode")).intValue());
            var persisted = jdbc.queryForObject("""
                    SELECT a.native_identity_json FROM native_event_inbox e
                    JOIN attempt_intent a ON a.id = e.attempt_id
                    WHERE a.attempt_id = ? AND a.state = 'SUCCEEDED' AND e.source = ?
                      AND e.event_id = ? AND e.processed_at IS NOT NULL
                    """, String.class, f.token, queue, terminal.evidence().reference());
            assertEquals(receipt, Fixture.JSON.readValue(persisted, ScopedNativeIdentity.class));
        }
    }
}
