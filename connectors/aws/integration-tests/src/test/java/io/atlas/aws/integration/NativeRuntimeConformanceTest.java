package io.atlas.aws.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.NativeEvent;
import io.atlas.platform.contracts.NativeEventDecoder;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import io.atlas.platform.contracts.ScopedNativeIdentity;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.runtime.NativeEventIngress;
import io.atlas.platform.runtime.NativeEventIngress.Decision;
import io.atlas.platform.runtime.TargetRegistry;
import io.atlas.platform.runtime.WorkerRuntime;
import io.atlas.platform.testkit.MockAtlas;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "atlas.native.conformance", matches = "true")
class NativeRuntimeConformanceTest {
    private static final WorkerRoute SYNC = WorkerRoute.aws("lambda-sync", "LAMBDA_SYNC");
    private static final WorkerRoute ASYNC = WorkerRoute.aws("lambda-async", "LAMBDA_ASYNC");
    private static final String BROKER = System.getenv().getOrDefault("ATLAS_SMOKE_KAFKA", "127.0.0.1:39092");
    private static final String DB = System.getenv().getOrDefault("ATLAS_SMOKE_JDBC", "jdbc:postgresql://127.0.0.1:45432/");
    private static final Path COMPOSE = Path.of("..", "compose", "compose.yaml").toAbsolutePath().normalize();
    private static final com.fasterxml.jackson.databind.ObjectMapper MAPPER = ContractJson.mapper();

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @Import(WorkerRuntime.class)
    static class Assembly {}

    @Test
    void independentNativeAssembliesRecoverAndApplyOnlyBoundEvents() throws Exception {
        var sync = new FakeAdapter();
        var async = new FakeAdapter();
        ConfigurableApplicationContext syncContext = start(SYNC, sync);
        try (var asyncContext = start(ASYNC, async); var atlas = new MockAtlas(BROKER, List.of(SYNC, ASYNC))) {
            var events = new ObservationCollector(atlas);
            var asyncCommand = command(atlas, ASYNC, "hold");
            var syncCommand = command(atlas, SYNC, "success");
            atlas.send(ASYNC, asyncCommand);
            var early = async.started(attemptId(asyncCommand));
            atlas.send(SYNC, syncCommand);
            events.await(syncCommand, "SUCCEEDED");
            events.await(asyncCommand, "SUBMITTING");
            assertFalse(asyncContext.getBean(JdbcTemplate.class).queryForObject(
                    "SELECT has_database_privilege(current_user, 'atlas_lambda_sync', 'CONNECT')", Boolean.class));
            var ingress = asyncContext.getBean(NativeEventIngress.class);
            var earlyEvent = event(early, "destination-1", early.command().tenantId());
            assertEquals(Decision.QUARANTINED, ingress.accept(early.target(), "wrong-source", earlyEvent));
            assertEquals(Decision.QUARANTINED, ingress.accept(early.target(), FakeAdapter.SOURCE,
                    event(early, "destination-wrong-tenant", "unapproved")));
            assertEquals(Decision.STAGED, ingress.accept(early.target(), FakeAdapter.SOURCE, earlyEvent));
            assertEquals(Decision.DUPLICATE, ingress.accept(early.target(), FakeAdapter.SOURCE, earlyEvent));
            assertEquals(Decision.QUARANTINED, ingress.accept(early.target(), FakeAdapter.SOURCE,
                    conflictingEvent(earlyEvent)));
            assertEquals(List.of("SUBMITTING"), events.statuses(asyncCommand));
            async.unblock(attemptId(asyncCommand));
            events.await(asyncCommand, "SUCCEEDED");
            assertEquals(List.of("SUBMITTING", "SUBMITTED", "SUCCEEDED"), events.statuses(asyncCommand));

            var denied = command(atlas, ASYNC, "success").put("tenantId", "wrong-tenant");
            atlas.send(ASYNC, denied);
            var wrongKey = command(atlas, ASYNC, "success");
            atlas.send(ASYNC.commandTopic(), "finance:wrong-key", wrongKey);
            var jdbc = asyncContext.getBean(JdbcTemplate.class);
            String deniedFingerprint = ContractJson.digest(MAPPER.writeValueAsString(denied));
            String badKeyFingerprint = ContractJson.digest(MAPPER.writeValueAsString(wrongKey));
            waitFor(() -> count(jdbc, "SELECT count(*) FROM command_quarantine WHERE fingerprint IN (?, ?)",
                    deniedFingerprint, badKeyFingerprint) == 2);

            var ambiguous = command(atlas, SYNC, "uncertain");
            atlas.send(SYNC, ambiguous);
            events.await(ambiguous, "UNKNOWN");
            var abandoned = command(atlas, SYNC, "hold");
            atlas.send(SYNC, abandoned);
            sync.started(attemptId(abandoned));
            var syncDb = syncContext.getBean(JdbcTemplate.class);
            syncDb.update("UPDATE attempt_intent SET lease_until = now() - interval '1 second' WHERE attempt_id = ?",
                    attemptId(abandoned));
            sync.unblock(attemptId(abandoned));
            events.await(abandoned, "UNKNOWN");
            syncContext.close();

            var whileSyncDown = command(atlas, ASYNC, "hold");
            atlas.send(ASYNC, whileSyncDown);
            var late = async.started(attemptId(whileSyncDown));
            events.await(whileSyncDown, "SUBMITTING");
            async.unblock(attemptId(whileSyncDown));
            events.await(whileSyncDown, "SUBMITTED");
            assertEquals(List.of("SUBMITTING", "SUBMITTED"), events.statuses(whileSyncDown));
            var lateEvent = event(late, "destination-late", late.command().tenantId());
            assertEquals(Decision.STAGED, ingress.accept(late.target(), FakeAdapter.SOURCE, lateEvent));
            events.await(whileSyncDown, "SUCCEEDED");

            syncContext = start(SYNC, sync);
            atlas.send(SYNC, ambiguous);
            var equivalent = ambiguous.deepCopy().put("eventId", java.util.UUID.randomUUID().toString());
            atlas.send(SYNC, equivalent);
            var conflict = equivalent.deepCopy();
            conflict.withObject("/parameters").put("scenario", "success");
            atlas.send(SYNC, conflict);
            var newEventConflict = conflict.deepCopy().put("eventId", java.util.UUID.randomUUID().toString());
            atlas.send(SYNC, newEventConflict);
            var afterRestart = command(atlas, SYNC, "success");
            atlas.send(SYNC, afterRestart);
            events.await(afterRestart, "SUCCEEDED");
            assertEquals(1, sync.calls(attemptId(ambiguous)));
            assertEquals(1, sync.calls(attemptId(abandoned)));
            assertEquals(List.of("SUBMITTING", "UNKNOWN"), events.statuses(ambiguous));
            assertEquals(List.of("SUBMITTING", "UNKNOWN"), events.statuses(abandoned));
            var restartedDb = syncContext.getBean(JdbcTemplate.class);
            String conflictingEvent = ContractJson.digest(MAPPER.writeValueAsString(conflict));
            String conflictingAttempt = ContractJson.digest(MAPPER.writeValueAsString(newEventConflict));
            waitFor(() -> count(restartedDb, "SELECT count(*) FROM command_quarantine WHERE fingerprint IN (?, ?)",
                    conflictingEvent, conflictingAttempt) == 2);

            if (Boolean.getBoolean("atlas.manage.compose")) {
                verifyBrokerInterruption(atlas, async, jdbc, events);
            }
        } finally {
            syncContext.close();
        }
    }

    @Test
    void registryPinsVersionsAcrossRestartAndEnforcesRevocationBeforeDispatch() throws Exception {
        var provider = new FakeAdapter();
        String ref = "versioned-" + java.util.UUID.randomUUID();
        try (var atlas = new MockAtlas(BROKER, List.of(SYNC))) {
            var first = command(atlas, SYNC, "success").put("targetRef", ref);
            var revoked = command(atlas, SYNC, "success").put("targetRef", ref).put("targetVersion", 3);
            var second = command(atlas, SYNC, "success").put("targetRef", ref).put("targetVersion", 2);
            // Process Kafka intake but hold scheduled dispatch until the worker restarts.
            try (var intake = start(SYNC, provider, true)) {
                var jdbc = intake.getBean(JdbcTemplate.class);
                var registry = intake.getBean(TargetRegistry.class);
                var base = (ObjectNode) MAPPER.readTree(Path.of("..", "workers", "lambda-sync",
                        "fixtures", "registry.v1.json").toFile()).at("/targets/0");
                base.put("targetRef", ref);
                registry.register(MAPPER.treeToValue(base, AuthorizedTarget.class));
                assertThrows(org.springframework.dao.DataAccessException.class, () -> jdbc.update("""
                        INSERT INTO target_registry(binding)
                        VALUES (jsonb_set(?::jsonb, '{configuration,sessionToken}', '"forbidden"'))
                        """, base.deepCopy().put("targetVersion", 9).toString()));
                atlas.send(SYNC, first);
                atlas.send(SYNC, first);
                waitFor(() -> count(jdbc, "SELECT count(*) FROM attempt_intent WHERE attempt_id = ? AND state = 'PENDING'",
                        attemptId(first)) == 1);

                var changed = MAPPER.readValue(base.toString().replace("111122223333", "444455556666")
                        .replace("us-east-1", "ap-southeast-2"), ObjectNode.class);
                assertThrows(IllegalArgumentException.class, () ->
                        registry.register(MAPPER.treeToValue(changed, AuthorizedTarget.class)));
                registry.register(MAPPER.treeToValue(changed.put("targetVersion", 2), AuthorizedTarget.class));
                registry.register(MAPPER.treeToValue(base.put("targetVersion", 3), AuthorizedTarget.class));
                jdbc.update("INSERT INTO target_registry(binding) VALUES (?::jsonb)",
                        base.deepCopy().put("targetVersion", 5).put("roleArn", "wrong-role").toString());
                atlas.send(SYNC, revoked);
                waitFor(() -> count(jdbc, "SELECT count(*) FROM attempt_intent WHERE attempt_id = ?",
                        attemptId(revoked)) == 1);
                assertEquals(1, jdbc.update("""
                        UPDATE target_registry SET status = 'DISABLED'
                        WHERE tenant_id = 'finance' AND target_ref = ? AND target_version = 3
                        """, ref));
                assertThrows(org.springframework.dao.DataAccessException.class, () ->
                        jdbc.update("UPDATE target_registry SET status = 'ACTIVE' WHERE target_ref = ? AND target_version = 3", ref));
                assertThrows(org.springframework.dao.DataAccessException.class, () ->
                        jdbc.update("UPDATE attempt_intent SET target_json = NULL WHERE attempt_id = ?", attemptId(first)));

                for (var denied : List.of(
                        command(atlas, SYNC, "success").put("targetRef", ref + "-missing"),
                        command(atlas, SYNC, "success").put("targetRef", ref).put("targetVersion", 4),
                        command(atlas, SYNC, "success").put("targetRef", ref).put("targetVersion", 5),
                        command(atlas, SYNC, "success").put("targetRef", ref).put("targetVersion", 3),
                        command(atlas, SYNC, "success").put("targetRef", ref).put("tenantId", "other"),
                        command(atlas, SYNC, "success").put("targetRef", ref).put("applicationId", "other"),
                        command(atlas, SYNC, "success").put("targetRef", ref).put("jobType", ASYNC.jobType()))) {
                    atlas.send(SYNC, denied);
                    var digest = ContractJson.digest(MAPPER.writeValueAsString(denied));
                    waitFor(() -> count(jdbc, "SELECT count(*) FROM command_quarantine WHERE fingerprint = ?", digest) == 1);
                    assertEquals(0, count(jdbc, "SELECT count(*) FROM attempt_intent WHERE attempt_id = ?", attemptId(denied)));
                }
            }
            try (var worker = start(SYNC, provider)) {
                var observations = new ObservationCollector(atlas);
                atlas.send(SYNC, first);
                atlas.send(SYNC, second);
                observations.await(first, "SUCCEEDED");
                observations.await(second, "SUCCEEDED");
                var failed = observations.await(revoked, "FAILED").observation();
                assertEquals("TARGET_REVOKED_OR_MISSING", failed.evidence().reference());
                assertFalse(provider.calls.containsKey(attemptId(revoked)));
                assertEquals(1, provider.calls(attemptId(first)));
                assertEquals("111122223333", provider.started(attemptId(first)).target().accountId());
                var next = provider.started(attemptId(second)).target();
                assertEquals("444455556666", next.accountId());
                assertEquals("ap-southeast-2", next.region());
                assertEquals(4, count(worker.getBean(JdbcTemplate.class),
                        "SELECT count(*) FROM target_registry WHERE target_ref = ?", ref));
            }
        }
    }

    private void verifyBrokerInterruption(MockAtlas atlas, FakeAdapter provider, JdbcTemplate jdbc,
            ObservationCollector events) throws Exception {
        var command = command(atlas, ASYNC, "hold");
        atlas.send(ASYNC, command);
        provider.started(attemptId(command));
        events.await(command, "SUBMITTING");
        compose("pause", "kafka");
        String pendingId;
        try {
            provider.unblock(attemptId(command));
            waitFor(() -> count(jdbc, """
                    SELECT count(*) FROM observation_outbox o JOIN attempt_intent a ON a.id = o.attempt_id
                    WHERE a.attempt_id = ? AND o.sequence = 2 AND o.published_at IS NULL AND o.fence > 0
                    """, attemptId(command)) == 1);
            pendingId = jdbc.queryForObject("""
                    SELECT event_id FROM observation_outbox o JOIN attempt_intent a ON a.id = o.attempt_id
                    WHERE a.attempt_id = ? AND o.sequence = 2
                    """, String.class, attemptId(command));
            // Keep the broker down long enough for the relay's five-second timeout.
            Thread.sleep(6_000);
        } finally {
            compose("unpause", "kafka");
        }
        var received = events.await(command, "SUBMITTED");
        assertEquals(pendingId, received.observation().eventId());
        waitFor(() -> count(jdbc, "SELECT count(*) FROM observation_outbox WHERE event_id = ? AND published_at IS NOT NULL",
                pendingId) == 1);
        assertEquals(1, provider.calls(attemptId(command)));
    }

    private static ConfigurableApplicationContext start(WorkerRoute route, FakeAdapter adapter) throws Exception {
        return start(route, adapter, false);
    }

    private static ConfigurableApplicationContext start(WorkerRoute route, FakeAdapter adapter, boolean intakeOnly)
            throws Exception {
        String worker = route.workerId().substring(4);
        String suffix = worker.replace('-', '_');
        var registry = Path.of("..", "workers", worker, "fixtures", "registry.v1.json");
        var workerContext = new SpringApplicationBuilder(Assembly.class).web(WebApplicationType.NONE).profiles("native")
                .initializers(context -> {
                    var generic = (GenericApplicationContext) context;
                    if (intakeOnly) {
                        generic.registerBean(org.springframework.scheduling.support.NoOpTaskScheduler.class);
                    }
                    generic.registerBean(WorkerRoute.class, () -> route);
                    generic.registerBean(FakeAdapter.class, () -> adapter);
                })
                .properties(Map.ofEntries(
                        Map.entry("logging.level.org.apache.kafka", "WARN"),
                        Map.entry("spring.task.scheduling.pool.size", "4"),
                        Map.entry("spring.kafka.bootstrap-servers", BROKER),
                        Map.entry("spring.kafka.consumer.group-id", "conformance-atlas-worker-" + route.workerId() + "-v1"),
                        Map.entry("spring.kafka.consumer.auto-offset-reset", "earliest"),
                        Map.entry("spring.kafka.consumer.enable-auto-commit", "false"),
                        Map.entry("spring.kafka.consumer.key-deserializer", "org.apache.kafka.common.serialization.StringDeserializer"),
                        Map.entry("spring.kafka.consumer.value-deserializer", "org.apache.kafka.common.serialization.StringDeserializer"),
                        Map.entry("spring.kafka.producer.key-serializer", "org.apache.kafka.common.serialization.StringSerializer"),
                        Map.entry("spring.kafka.producer.value-serializer", "org.apache.kafka.common.serialization.StringSerializer"),
                        Map.entry("spring.kafka.producer.acks", "all"),
                        Map.entry("spring.kafka.producer.properties.max.block.ms", "5000"),
                        Map.entry("spring.kafka.producer.properties.delivery.timeout.ms", "15000"),
                        Map.entry("spring.kafka.producer.properties.request.timeout.ms", "10000"),
                        Map.entry("spring.datasource.url", DB + "atlas_" + suffix),
                        Map.entry("spring.datasource.username", "atlas_" + suffix),
                        Map.entry("spring.datasource.password", "local_" + suffix),
                        Map.entry("atlas.worker.command-topic", route.commandTopic()),
                        Map.entry("atlas.worker.observation-topic", route.observationTopic())))
                .run();
        var binding = MAPPER.readTree(registry.toFile()).at("/targets/0");
        workerContext.getBean(TargetRegistry.class)
                .register(MAPPER.treeToValue(binding, AuthorizedTarget.class));
        return workerContext;
    }

    private static ObjectNode command(MockAtlas atlas, WorkerRoute route, String scenario) {
        return atlas.command(route, scenario).put("tenantId", "finance").put("applicationId", "reconciliation")
                .put("targetRef", "finance-" + route.workerId().substring(4));
    }

    private static String attemptId(ObjectNode command) {
        return command.path("attemptId").asText();
    }

    private int count(JdbcTemplate jdbc, String sql, Object... args) {
        return jdbc.queryForObject(sql, Integer.class, args);
    }

    private static void waitFor(BooleanSupplier condition) throws InterruptedException {
        var end = Instant.now().plusSeconds(75);
        while (!condition.getAsBoolean() && Instant.now().isBefore(end)) {
            Thread.sleep(100);
        }
        assertTrue(condition.getAsBoolean(), "Timed out waiting for durable conformance state");
    }

    private void compose(String action, String service) throws Exception {
        var process = new ProcessBuilder("docker", "compose", "-f", COMPOSE.toString(), action, service)
                .inheritIO().start();
        assertTrue(process.waitFor(25, TimeUnit.SECONDS));
        assertEquals(0, process.exitValue());
    }

    private static NativeEvent event(NativeAdapter.Attempt<String> attempt, String id, String tenant) {
        var command = attempt.command();
        return new NativeEvent(id, tenant, command.jobRunId(), command.attemptId(), command.targetRef(),
                command.targetVersion(), attempt.correlationToken(), FakeAdapter.terminal(attempt, "DESTINATION_RESULT"));
    }

    private NativeEvent conflictingEvent(NativeEvent input) {
        var outcome = new NativeAdapter.Outcome(NativeAdapter.OutcomeKind.EVIDENCE, Status.FAILED,
                input.outcome().identity(), "FAILED", new Evidence("FAKE_NATIVE", "DESTINATION_FAILURE"));
        return new NativeEvent(input.eventId(), input.tenantId(), input.jobRunId(), input.attemptId(),
                input.targetRef(), input.targetVersion(), input.correlationToken(), outcome);
    }

    private record ObservationCollector(MockAtlas atlas, Map<String, LinkedHashMap<String, MockAtlas.Received>> seen) {
        private ObservationCollector(MockAtlas atlas) {
            this(atlas, new LinkedHashMap<>());
        }

        private MockAtlas.Received await(ObjectNode command, String status) {
            String attempt = attemptId(command);
            Predicate<MockAtlas.Received> matched = received -> status.equals(received.observation().executionStatus());
            var deadline = Instant.now().plusSeconds(75);
            while (Instant.now().isBefore(deadline)) {
                var result = seen.getOrDefault(attempt, new LinkedHashMap<>()).values().stream().filter(matched).findFirst();
                if (result.isPresent()) {
                    return result.get();
                }
                for (var received : atlas.poll(Duration.ofMillis(200))) {
                    var observed = received.observation();
                    assertEquals("finance:" + observed.jobRunId(), received.key());
                    assertEquals(WorkerRoute.aws(observed.workerId().substring(4),
                            observed.workerId().equals(SYNC.workerId()) ? SYNC.jobType() : ASYNC.jobType()).observationTopic(),
                            received.topic());
                    var stream = seen.computeIfAbsent(observed.attemptId(), key -> new LinkedHashMap<>());
                    if (!stream.containsKey(observed.eventId())) {
                        assertEquals(stream.size() + 1L, observed.observationSequence());
                        stream.put(observed.eventId(), received);
                    }
                }
            }
            return fail("Timed out waiting for " + status + " for " + attempt + " already saw " + statuses(command));
        }

        private List<String> statuses(ObjectNode command) {
            return new ArrayList<>(seen.getOrDefault(attemptId(command), new LinkedHashMap<>()).values())
                    .stream().map(event -> event.observation().executionStatus()).toList();
        }
    }

    static final class FakeAdapter implements NativeAdapter<String>, NativeEventDecoder {
        static final String SOURCE = "arn:aws:sqs:us-east-1:111122223333:conformance";
        private final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<Attempt<String>>> started = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<Void>> holds = new ConcurrentHashMap<>();

        @Override public void validateTarget(AuthorizedTarget target) {}

        @Override public String parameters(AuthorizedTarget target, JsonNode raw) {
            return raw.path("scenario").textValue();
        }

        @Override public java.util.Optional<String> source(AuthorizedTarget target) {
            return java.util.Optional.of(SOURCE);
        }

        @Override public NativeEvent decode(AuthorizedTarget target, JsonNode raw) {
            throw new UnsupportedOperationException("Test supplies already normalized evidence");
        }

        @Override public Receipt submit(Attempt<String> attempt) {
            String id = attempt.command().attemptId();
            calls.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            var hold = holds.computeIfAbsent(id, ignored -> new CompletableFuture<>());
            started.computeIfAbsent(id, ignored -> new CompletableFuture<>()).complete(attempt);
            if ("uncertain".equals(attempt.parameters())) {
                return new Receipt(Disposition.UNCERTAIN, null, null, new Evidence("FAKE_NATIVE", "RESPONSE_LOST"), null);
            }
            if ("hold".equals(attempt.parameters())) {
                hold.orTimeout(45, TimeUnit.SECONDS).join();
                return new Receipt(Disposition.ACKNOWLEDGED, identity(attempt), "HTTP_202",
                        new Evidence("FAKE_NATIVE", "ACCEPTED"), null);
            }
            var terminal = terminal(attempt, "SYNC_RESPONSE");
            return new Receipt(Disposition.ACKNOWLEDGED, identity(attempt), "RETURNED", terminal.evidence(), terminal);
        }

        private Attempt<String> started(String id) throws Exception {
            return started.computeIfAbsent(id, ignored -> new CompletableFuture<>()).get(45, TimeUnit.SECONDS);
        }

        private void unblock(String id) {
            holds.get(id).complete(null);
        }

        private int calls(String id) {
            return calls.get(id).get();
        }

        private static ScopedNativeIdentity identity(Attempt<String> attempt) {
            return new ScopedNativeIdentity(attempt.target().accountId(), attempt.target().region(),
                    attempt.target().resourceArn(), attempt.correlationToken());
        }

        private static Outcome terminal(Attempt<String> attempt, String reference) {
            return new Outcome(OutcomeKind.EVIDENCE, Status.SUCCEEDED, identity(attempt), "SUCCEEDED",
                    new Evidence("FAKE_NATIVE", reference));
        }
    }
}
