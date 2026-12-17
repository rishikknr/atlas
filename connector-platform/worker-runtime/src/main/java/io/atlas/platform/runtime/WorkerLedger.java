package io.atlas.platform.runtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.NativeEvent;
import io.atlas.platform.contracts.ScopedNativeIdentity;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import io.atlas.platform.contracts.NativeExecutionAdapter.Submission;
import io.atlas.platform.contracts.NativeObservationAdapter.Result;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

final class WorkerLedger {
    private final ObjectMapper mapper = ContractJson.mapper();
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final String observationTopic;

    record Attempt(long id, ExecutionCommand command, String state, String nativeId, long sequence,
                   long fence, boolean cancelRequested, AuthorizedTarget target,
                   String correlationToken, Instant dispatchedAt, ScopedNativeIdentity identity, Control control) {}

    record Control(String id, String action) {}

    record Outbound(long id, long fence, String topic, String key, String payload) {}

    WorkerLedger(JdbcTemplate jdbc, TransactionTemplate transaction,
            @Value("${atlas.worker.observation-topic}") String observationTopic) {
        this.jdbc = jdbc;
        this.transaction = transaction;
        this.observationTopic = observationTopic;
    }

    void stage(ConsumerRecord<String, String> record, JsonNode raw, ExecutionCommand command, TargetRegistry registry) {
        transaction.executeWithoutResult(status -> {
            String eventFingerprint = ContractJson.fingerprint(mapper, raw);
            int inserted = jdbc.update("""
                    INSERT INTO command_inbox (tenant_id, event_id, fingerprint) VALUES (?, ?, ?)
                    ON CONFLICT DO NOTHING
                    """, command.tenantId(), command.eventId(), eventFingerprint);
            if (inserted == 0) {
                String previous = jdbc.queryForObject("""
                        SELECT fingerprint FROM command_inbox WHERE tenant_id = ? AND event_id = ?
                        """, String.class, command.tenantId(), command.eventId());
                if (!eventFingerprint.equals(previous)) {
                    quarantine(record, "CONFLICTING_EVENT_ID");
                }
                return;
            }

            AuthorizedTarget target = registry == null ? null : registry.resolve(command);
            String binding = ContractJson.fingerprint(mapper, mapper.valueToTree(command.attemptBinding()));
            if (command.requestsExecution()) {
                stageAttempt(record, raw, command, binding, target);
            } else {
                stageControl(record, command, binding);
            }
        });
    }

    private void stageAttempt(ConsumerRecord<String, String> record, JsonNode raw, ExecutionCommand command,
            String binding, AuthorizedTarget target) {
        ObjectNode equivalent = raw.deepCopy();
        equivalent.remove(java.util.List.of("eventId", "occurredAt", "correlationId", "causationId"));
        String fingerprint = ContractJson.fingerprint(mapper, equivalent);
        var created = jdbc.query("""
                INSERT INTO attempt_intent (tenant_id, job_run_id, attempt_id, idempotency_key,
                                            fingerprint, binding, command_json, target_json, correlation_token)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING RETURNING id
                """, (row, index) -> row.getLong(1), command.tenantId(), command.jobRunId(),
                command.attemptId(), command.idempotencyKey(), fingerprint, binding, serialize(command),
                target == null ? null : serialize(target), target == null ? null : UUID.randomUUID());
        if (!created.isEmpty()) {
            publish(created.getFirst(), command, 1, "COMMAND_ACCEPTED", "SUBMITTING", null, null,
                    new Evidence("WORKER_LEDGER", "COMMAND_PERSISTED"), null);
            jdbc.update("UPDATE attempt_intent SET sequence = 1 WHERE id = ?", created.getFirst());
            return;
        }
        var previous = jdbc.queryForList("""
                SELECT fingerprint FROM attempt_intent WHERE tenant_id = ? AND job_run_id = ? AND attempt_id = ?
                """, String.class, command.tenantId(), command.jobRunId(), command.attemptId());
        if (!previous.equals(java.util.List.of(fingerprint))) {
            quarantine(record, "CONFLICTING_ATTEMPT_OR_IDEMPOTENCY_KEY");
        }
    }

    private void stageControl(ConsumerRecord<String, String> record, ExecutionCommand command, String binding) {
        // Serialize a late cancel against dispatch. Early controls remain durable by immutable route binding.
        var existing = jdbc.query("""
                SELECT binding, idempotency_key FROM attempt_intent WHERE tenant_id = ? AND job_run_id = ? AND attempt_id = ?
                FOR UPDATE
                """, (row, index) -> java.util.Map.entry(row.getString(1), row.getString(2)),
                command.tenantId(), command.jobRunId(), command.attemptId());
        if (!existing.isEmpty() && (!existing.getFirst().getKey().equals(binding)
                || command.idempotencyKey() != null && !existing.getFirst().getValue().equals(command.idempotencyKey()))) {
            quarantine(record, "CONTROL_ROUTE_MISMATCH");
            return;
        }
        int inserted = jdbc.update("""
                INSERT INTO control_inbox (tenant_id, control_request_id, binding, control_action, idempotency_key)
                VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING
                """, command.tenantId(), command.controlRequestId(), binding, command.controlAction(), command.idempotencyKey());
        if (inserted == 0) {
            boolean same = Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT binding = ? AND control_action = ? AND idempotency_key IS NOT DISTINCT FROM ?
                    FROM control_inbox
                    WHERE tenant_id = ? AND control_request_id = ?
                    """, Boolean.class, binding, command.controlAction(), command.idempotencyKey(), command.tenantId(), command.controlRequestId()));
            if (!same) {
                quarantine(record, "CONFLICTING_CONTROL_ID");
            }
        }
    }

    void quarantine(ConsumerRecord<String, String> record, String reason) {
        jdbc.update("""
                INSERT INTO command_quarantine (topic, partition_id, record_offset, fingerprint, reason)
                VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING
                """, record.topic(), record.partition(), record.offset(),
                ContractJson.digest(java.util.Objects.toString(record.value(), "")), reason);
    }

    Optional<Attempt> claim(boolean nativeMode, boolean dispatch) {
        return claim(nativeMode, dispatch, false);
    }

    Optional<Attempt> claim(boolean nativeMode, boolean dispatch, boolean eventDriven) {
        return transaction.execute(status -> {
            String candidates = !nativeMode ? """
                    state IN ('PENDING', 'DISPATCHING', 'SUBMITTED', 'RUNNING')
                    """ : dispatch ? """
                    state IN ('PENDING', 'DISPATCHING')
                    """ : """
                    (state IN ('SUBMITTED', 'RUNNING', 'UNKNOWN') OR sequence > 1 AND EXISTS (
                        SELECT 1 FROM control_inbox c WHERE c.binding = a.binding AND c.processed_at IS NULL))
                    AND state NOT IN ('PENDING', 'DISPATCHING')
                    """;
            if (eventDriven) {
                candidates = """
                        state NOT IN ('PENDING', 'DISPATCHING') AND (
                            EXISTS (SELECT 1 FROM native_event_inbox e
                                    WHERE e.attempt_id = a.id AND e.processed_at IS NULL)
                            OR EXISTS (SELECT 1 FROM control_inbox c
                                       WHERE c.binding = a.binding AND c.processed_at IS NULL
                                         AND (c.idempotency_key IS NULL OR c.idempotency_key = a.idempotency_key))
                            OR (state IN ('SUBMITTED', 'RUNNING')
                                AND COALESCE(last_evidence_at, dispatched_at) < now() - interval '30 minutes'))
                        """;
            }
            var rows = jdbc.query("""
                    SELECT id, command_json, state, native_id, sequence, fence, binding, target_json,
                           correlation_token, native_identity_json, dispatched_at
                    FROM attempt_intent a
                    WHERE available_at <= now() AND (lease_until IS NULL OR lease_until <= now())
                      AND (target_json IS NOT NULL) = ? AND
                    """ + candidates + " ORDER BY available_at, id LIMIT 1 FOR UPDATE SKIP LOCKED",
                    (row, index) -> new ClaimRow(row.getLong("id"), row.getString("command_json"),
                            row.getString("state"), row.getString("native_id"), row.getLong("sequence"),
                            row.getLong("fence"), row.getString("binding"), row.getString("target_json"),
                            row.getString("correlation_token"), row.getString("native_identity_json"),
                            row.getObject("dispatched_at", java.time.OffsetDateTime.class)), nativeMode);
            if (rows.isEmpty()) {
                return Optional.empty();
            }

            ClaimRow row = rows.getFirst();
            ExecutionCommand command = decode(row.command(), ExecutionCommand.class);
            boolean cancel = Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT EXISTS (SELECT 1 FROM control_inbox WHERE binding = ? AND control_action = 'CANCEL'
                        AND (idempotency_key IS NULL OR idempotency_key = ?))
                    """, Boolean.class, row.binding(), command.idempotencyKey()));
            Control control = nativeMode && !dispatch ? nextControl(row, command) : null;
            Instant dispatchedAt = row.dispatchedAt() == null ? null : row.dispatchedAt().toInstant();
            if ("PENDING".equals(row.state())) {
                dispatchedAt = Instant.now();
            }
            Attempt attempt = new Attempt(row.id(), command, row.state(), row.nativeId(), row.sequence(),
                    row.fence() + 1, cancel, decode(row.target(), AuthorizedTarget.class), row.token(),
                    dispatchedAt, decode(row.identity(), ScopedNativeIdentity.class), control);
            jdbc.update("""
                    UPDATE attempt_intent SET state = ?, fence = ?, lease_until = now() + interval '60 seconds',
                        dispatched_at = ?
                    WHERE id = ?
                    """, "PENDING".equals(row.state()) ? "DISPATCHING" : row.state(), attempt.fence(),
                    dispatchedAt == null ? null : java.sql.Timestamp.from(dispatchedAt), attempt.id());

            if ("DISPATCHING".equals(row.state())) {
                finish(attempt, "UNCERTAIN", "UNKNOWN", null, null,
                        new Evidence("WORKER_LEDGER", "SUBMISSION_LEASE_EXPIRED"));
                return Optional.empty();
            }
            if ("PENDING".equals(row.state()) && (cancel || !Instant.now().isBefore(command.submissionDeadlineAt()))) {
                finish(attempt, cancel ? "CONTROL_OBSERVATION" : "SUBMISSION_REJECTED",
                        cancel ? "CANCELLED" : "FAILED", null, null,
                        new Evidence("WORKER_LEDGER", cancel ? "CANCELLED_BEFORE_SUBMIT" : "DEADLINE_EXPIRED"));
                return Optional.empty();
            }
            if (nativeMode && !dispatch && applyBufferedEvent(attempt)) {
                return Optional.empty();
            }
            return Optional.of(attempt);
        });
    }

    private Control nextControl(ClaimRow row, ExecutionCommand command) {
        jdbc.update("""
                UPDATE control_inbox SET processed_at = now()
                WHERE binding = ? AND processed_at IS NULL AND idempotency_key <> ?
                """, row.binding(), command.idempotencyKey());
        return jdbc.query("""
                SELECT control_request_id, control_action FROM control_inbox
                WHERE binding = ? AND processed_at IS NULL
                ORDER BY received_at, control_request_id LIMIT 1
                """, (result, index) -> new Control(result.getString(1), result.getString(2)), row.binding())
                .stream().findFirst().orElse(null);
    }

    private record ClaimRow(long id, String command, String state, String nativeId, long sequence,
                            long fence, String binding, String target, String token, String identity,
                            java.time.OffsetDateTime dispatchedAt) {}

    private record DispatchCheck(boolean cancelled, boolean authorized) {}

    boolean beginSubmission(Attempt attempt) {
        return transaction.execute(status -> {
            var valid = jdbc.query("""
                    SELECT binding FROM attempt_intent WHERE id = ? AND fence = ? AND lease_until > now()
                        AND state = 'DISPATCHING' FOR UPDATE
                    """, (row, index) -> row.getString(1), attempt.id(), attempt.fence());
            if (valid.isEmpty()) {
                return false;
            }
            // Check revocation and cancellation together after locking the attempt. A
            // concurrent disable serializes against this share lock until dispatch commits.
            var command = attempt.command();
            var check = jdbc.queryForObject("""
                    SELECT EXISTS (SELECT 1 FROM control_inbox WHERE binding = ? AND control_action = 'CANCEL'
                                    AND (idempotency_key IS NULL OR idempotency_key = ?)),
                           ? OR EXISTS (SELECT 1 FROM target_registry WHERE tenant_id = ?
                                        AND target_ref = ? AND target_version = ? AND status = 'ACTIVE'
                                        FOR SHARE)
                    """, (row, index) -> new DispatchCheck(row.getBoolean(1), row.getBoolean(2)),
                    valid.getFirst(), command.idempotencyKey(), attempt.target() == null,
                    command.tenantId(), command.targetRef(), command.targetVersion());
            boolean cancel = check.cancelled();
            if (cancel || !Instant.now().isBefore(attempt.command().submissionDeadlineAt())) {
                finish(attempt, cancel ? "CONTROL_OBSERVATION" : "SUBMISSION_REJECTED",
                        cancel ? "CANCELLED" : "FAILED", null, null,
                        new Evidence("WORKER_LEDGER", cancel ? "CANCELLED_BEFORE_SUBMIT" : "DEADLINE_EXPIRED"));
                return false;
            }
            if (!check.authorized()) {
                finish(attempt, "SUBMISSION_REJECTED", "FAILED", null, null,
                        new Evidence("WORKER_LEDGER", "TARGET_REVOKED_OR_MISSING"));
                return false;
            }
            return true;
        });
    }

    void recordNativeSubmission(Attempt attempt, NativeAdapter.Receipt receipt) {
        transaction.executeWithoutResult(status -> {
            switch (receipt.disposition()) {
                case ACKNOWLEDGED -> {
                    if (!attempt.target().contains(receipt.identity())) {
                        finish(attempt, "UNCERTAIN", "UNKNOWN", null, null,
                                new Evidence("WORKER_LEDGER", "INVALID_RECEIPT_SCOPE"));
                        return;
                    }
                    if (receipt.terminal() == null) {
                        finish(attempt, "SUBMISSION_ACKNOWLEDGED", "SUBMITTED", receipt.identity().executionId(),
                                receipt.nativeStatus(), receipt.evidence(), receipt.identity());
                    } else {
                        recordNativeOutcome(attempt, receipt.terminal(), false);
                    }
                }
                case REJECTED -> finish(attempt, "SUBMISSION_REJECTED", "FAILED", null,
                        receipt.nativeStatus(), receipt.evidence());
                case UNCERTAIN -> finish(attempt, "UNCERTAIN", "UNKNOWN", null,
                        receipt.nativeStatus(), receipt.evidence());
            }
        });
    }

    void recordNativeOutcome(Attempt attempt, NativeAdapter.Outcome outcome, boolean control) {
        transaction.executeWithoutResult(status -> {
            if (outcome.kind() == NativeAdapter.OutcomeKind.EVIDENCE
                    && validIdentity(attempt, outcome.identity()) && !terminal(attempt.state())
                    && (control || !attempt.state().equals(outcome.status().name()))) {
                String kind = outcome.isTerminal() ? "NATIVE_TERMINAL"
                        : control ? "RECONCILIATION" : "NATIVE_PROGRESS";
                finish(attempt, kind, outcome.status().name(), outcome.identity().executionId(),
                        outcome.nativeStatus(), outcome.evidence(), outcome.identity());
            } else if (control) {
                String result = terminal(attempt.state()) ? "ATTEMPT_ALREADY_TERMINAL"
                        : attempt.control().action() + "_" + outcome.kind().name();
                finish(attempt, "CONTROL_OBSERVATION", attempt.state(), attempt.nativeId(), null,
                        new Evidence("WORKER_LEDGER", result, java.util.Map.of("controlRequestId",
                                ContractJson.digest(attempt.control().id()))), attempt.identity());
            } else if (outcome.kind() == NativeAdapter.OutcomeKind.UNAVAILABLE
                    && !"UNKNOWN".equals(attempt.state())) {
                finish(attempt, "UNCERTAIN", "UNKNOWN", attempt.nativeId(), null,
                        new Evidence("WORKER_LEDGER", "NATIVE_EVIDENCE_UNAVAILABLE"), attempt.identity());
            } else {
                defer(attempt, outcome.kind() == NativeAdapter.OutcomeKind.EVIDENCE
                        && validIdentity(attempt, outcome.identity()));
            }
        });
    }

    private void defer(Attempt attempt, boolean freshEvidence) {
        jdbc.update("""
                UPDATE attempt_intent SET lease_until = NULL, available_at = now() + interval '5 seconds',
                    last_evidence_at = CASE WHEN ? THEN now() ELSE last_evidence_at END
                WHERE id = ? AND fence = ? AND lease_until > now()
                """, freshEvidence, attempt.id(), attempt.fence());
    }

    private boolean validIdentity(Attempt attempt, ScopedNativeIdentity identity) {
        return attempt.target().contains(identity) && (attempt.identity() == null || attempt.identity().equals(identity));
    }

    private boolean terminal(String state) {
        return switch (state) {
            case "SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT" -> true;
            default -> false;
        };
    }

    Optional<NativeEventLookup.Binding> findEventBinding(AuthorizedTarget target, String nativeId) {
        var matches = jdbc.query("""
                SELECT command_json, target_json, correlation_token, native_identity_json
                FROM attempt_intent WHERE native_id = ? AND native_identity_json IS NOT NULL
                  AND target_json::jsonb->>'accountId' = ? AND target_json::jsonb->>'region' = ?
                LIMIT 2
                """, (row, index) -> new NativeEventLookup.Binding(
                        decode(row.getString(1), ExecutionCommand.class),
                        decode(row.getString(2), AuthorizedTarget.class), row.getString(3),
                        decode(row.getString(4), ScopedNativeIdentity.class)), nativeId, target.accountId(), target.region());
        if (matches.isEmpty()) return Optional.empty();
        var binding = matches.getFirst();
        if (matches.size() != 1 || !binding.target().equals(target) || !target.contains(binding.identity())
                || !nativeId.equals(binding.identity().executionId())) {
            throw new IllegalArgumentException("AMBIGUOUS_OR_MISMATCHED_EVENT_BINDING");
        }
        return Optional.of(binding);
    }

    NativeEventIngress.Decision stageEvent(AuthorizedTarget target, String source, NativeEvent event) {
        return transaction.execute(status -> {
            String fingerprint = ContractJson.fingerprint(mapper, mapper.valueToTree(event));
            var attempts = jdbc.query("""
                    SELECT id, command_json, state, target_json, native_identity_json
                    FROM attempt_intent WHERE correlation_token = ? FOR UPDATE
                    """, (row, index) -> new EventBinding(row.getLong(1), decode(row.getString(2), ExecutionCommand.class),
                            row.getString(3), decode(row.getString(4), AuthorizedTarget.class),
                            decode(row.getString(5), ScopedNativeIdentity.class)),
                    UUID.fromString(event.correlationToken()));
            if (attempts.isEmpty()) {
                return denyEvent(source, fingerprint, "UNKNOWN_EVENT_ATTEMPT");
            }
            EventBinding bound = attempts.getFirst();
            var command = bound.command();
            var identity = event.outcome().identity();
            if (!target.equals(bound.target()) || !event.tenantId().equals(command.tenantId())
                    || !event.jobRunId().equals(command.jobRunId()) || !event.attemptId().equals(command.attemptId())
                    || !event.targetRef().equals(command.targetRef()) || event.targetVersion() != command.targetVersion()
                    || !target.contains(identity) || bound.identity() != null && !bound.identity().equals(identity)) {
                return denyEvent(source, fingerprint, "EVENT_BINDING_MISMATCH");
            }
            var previous = jdbc.queryForList("""
                    SELECT fingerprint FROM native_event_inbox WHERE attempt_id = ? AND source = ? AND event_id = ?
                    """, String.class, bound.id(), source, event.eventId());
            if (!previous.isEmpty()) {
                return previous.getFirst().equals(fingerprint) ? NativeEventIngress.Decision.DUPLICATE
                        : denyEvent(source, fingerprint, "CONFLICTING_NATIVE_EVENT_ID");
            }
            if ("PENDING".equals(bound.state()) || terminal(bound.state())) {
                return denyEvent(source, fingerprint, "NATIVE_EVENT_OUTSIDE_ACTIVE_ATTEMPT");
            }
            Long total = jdbc.queryForObject("""
                    SELECT count(*) FROM native_event_inbox WHERE attempt_id = ?
                    """, Long.class, bound.id());
            if (total != null && total >= 64) {
                String removed = jdbc.query("""
                        DELETE FROM native_event_inbox WHERE attempt_id = ? AND (source, event_id) = (
                            SELECT source, event_id FROM native_event_inbox
                            WHERE attempt_id = ? AND processed_at IS NOT NULL
                            ORDER BY received_at LIMIT 1)
                        RETURNING event_id
                        """, (row, index) -> row.getString(1), bound.id(), bound.id()).stream().findFirst().orElse(null);
                if (removed == null) {
                    return denyEvent(source, fingerprint, "NATIVE_EVENT_BUFFER_FULL");
                }
            }
            jdbc.update("""
                    INSERT INTO native_event_inbox (attempt_id, source, event_id, fingerprint, payload)
                    VALUES (?, ?, ?, ?, ?)
                    """, bound.id(), source, event.eventId(), fingerprint, serialize(event));
            jdbc.update("UPDATE attempt_intent SET available_at = now() WHERE id = ?", bound.id());
            return NativeEventIngress.Decision.STAGED;
        });
    }

    private record EventBinding(long id, ExecutionCommand command, String state, AuthorizedTarget target,
                                ScopedNativeIdentity identity) {}

    private NativeEventIngress.Decision denyEvent(String source, String fingerprint, String reason) {
        quarantineNative(source, fingerprint, reason);
        return NativeEventIngress.Decision.QUARANTINED;
    }

    void quarantineNative(String source, String fingerprint, String reason) {
        jdbc.update("""
                INSERT INTO native_event_quarantine (source, fingerprint, reason)
                VALUES (?, ?, ?) ON CONFLICT DO NOTHING
                """, source, fingerprint, reason);
    }

    private boolean applyBufferedEvent(Attempt attempt) {
        var pending = jdbc.query("""
                SELECT source, event_id, fingerprint, payload FROM native_event_inbox
                WHERE attempt_id = ? AND processed_at IS NULL ORDER BY received_at, source, event_id LIMIT 1
                """, (row, index) -> new BufferedEvent(row.getString(1), row.getString(2), row.getString(3),
                        decode(row.getString(4), NativeEvent.class)), attempt.id());
        if (pending.isEmpty()) {
            return false;
        }
        BufferedEvent event = pending.getFirst();
        jdbc.update("""
                UPDATE native_event_inbox SET processed_at = now()
                WHERE attempt_id = ? AND source = ? AND event_id = ?
                """, attempt.id(), event.source(), event.id());
        if (!validIdentity(attempt, event.event().outcome().identity()) || terminal(attempt.state())) {
            quarantineNative(event.source(), event.fingerprint(), "STALE_OR_MISMATCHED_BUFFERED_EVENT");
            defer(attempt, false);
        } else {
            var bufferedAttempt = new Attempt(attempt.id(), attempt.command(), attempt.state(), attempt.nativeId(),
                    attempt.sequence(), attempt.fence(), attempt.cancelRequested(), attempt.target(),
                    attempt.correlationToken(), attempt.dispatchedAt(), attempt.identity(), null);
            recordNativeOutcome(bufferedAttempt, event.event().outcome(), false);
        }
        return true;
    }

    private record BufferedEvent(String source, String id, String fingerprint, NativeEvent event) {}

    void recordSubmission(Attempt attempt, Submission submission) {
        transaction.executeWithoutResult(status -> {
            switch (submission.disposition()) {
                case ACKNOWLEDGED -> finish(attempt, "SUBMISSION_ACKNOWLEDGED", "SUBMITTED",
                        submission.nativeId(), submission.nativeStatus(), new Evidence("SIMULATOR", submission.evidenceRef()));
                case REJECTED -> finish(attempt, "SUBMISSION_REJECTED", "FAILED", null, null,
                        new Evidence("SIMULATOR", submission.evidenceRef()));
                case UNCERTAIN -> finish(attempt, "UNCERTAIN", "UNKNOWN", null, null,
                        new Evidence("SIMULATOR", submission.evidenceRef()));
            }
        });
    }

    void recordObservation(Attempt attempt, Result result) {
        String kind = switch (result.status()) {
            case RUNNING -> "NATIVE_PROGRESS";
            case UNKNOWN -> "UNCERTAIN";
            default -> "NATIVE_TERMINAL";
        };
        transaction.executeWithoutResult(status -> finish(attempt, kind, result.status().name(),
                attempt.nativeId(), result.nativeStatus(), new Evidence("SIMULATOR", result.evidenceRef())));
    }

    private void finish(Attempt attempt, String kind, String state, String nativeId, String nativeStatus,
            Evidence evidence) {
        finish(attempt, kind, state, nativeId, nativeStatus, evidence, null);
    }

    private void finish(Attempt attempt, String kind, String state, String nativeId, String nativeStatus,
            Evidence evidence, ScopedNativeIdentity identity) {
        long next = attempt.sequence() + 1;
        int updated = jdbc.update("""
                UPDATE attempt_intent SET state = ?, native_id = ?, sequence = ?, lease_until = NULL,
                    available_at = now() + interval '1 second', native_identity_json = ?,
                    last_evidence_at = CASE WHEN ? THEN now() ELSE last_evidence_at END
                WHERE id = ? AND fence = ? AND lease_until > now()
                """, state, nativeId, next, identity == null ? null : serialize(identity),
                !evidence.source().equals("WORKER_LEDGER"), attempt.id(), attempt.fence());
        if (updated == 1) {
            publish(attempt.id(), attempt.command(), next, kind, state, nativeId, nativeStatus, evidence, identity);
            if (attempt.control() != null && (kind.equals("CONTROL_OBSERVATION")
                    || kind.equals("RECONCILIATION"))) {
                markControlProcessed(attempt);
            }
            if (terminal(state)) {
                jdbc.update("UPDATE native_event_inbox SET processed_at = now() WHERE attempt_id = ? AND processed_at IS NULL",
                        attempt.id());
                if (attempt.control() != null && kind.equals("NATIVE_TERMINAL")) {
                    markControlProcessed(attempt);
                }
            }
        }
    }

    private void markControlProcessed(Attempt attempt) {
        jdbc.update("""
                UPDATE control_inbox SET processed_at = now() WHERE tenant_id = ? AND control_request_id = ?
                """, attempt.command().tenantId(), attempt.control().id());
    }

    private void publish(long attemptId, ExecutionCommand command, long sequence, String kind, String state,
            String nativeId, String nativeStatus, Evidence evidence, ScopedNativeIdentity identity) {
        var observation = ExecutionObservation.from(command, Instant.now(), sequence, kind, state,
                nativeId, nativeStatus, evidence, identity);
        jdbc.update("""
                INSERT INTO observation_outbox (attempt_id, sequence, event_id, partition_key, topic, payload)
                VALUES (?, ?, ?, ?, ?, ?)
                """, attemptId, sequence, observation.eventId(), command.key(), observationTopic, serialize(observation));
    }

    Optional<Outbound> claimOutbound() {
        return jdbc.query("""
                WITH next AS (
                    SELECT open.id FROM observation_outbox open
                    WHERE open.published_at IS NULL AND (open.lease_until IS NULL OR open.lease_until <= now())
                      AND NOT EXISTS (
                        SELECT 1 FROM observation_outbox earlier
                        WHERE earlier.attempt_id = open.attempt_id AND earlier.sequence < open.sequence
                          AND earlier.published_at IS NULL)
                    ORDER BY open.id LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                UPDATE observation_outbox outbox SET fence = fence + 1, lease_until = now() + interval '30 seconds'
                FROM next WHERE outbox.id = next.id
                RETURNING outbox.id, fence, topic, partition_key, payload
                """, (row, index) -> new Outbound(row.getLong("id"), row.getLong("fence"), row.getString("topic"),
                row.getString("partition_key"), row.getString("payload"))).stream().findFirst();
    }

    void markPublished(Outbound message) {
        jdbc.update("""
                UPDATE observation_outbox SET published_at = now(), lease_until = NULL
                WHERE id = ? AND fence = ?
                """, message.id(), message.fence());
    }

    private <T> T decode(String payload, Class<T> type) {
        if (payload == null) {
            return null;
        }
        try {
            return mapper.readValue(payload, type);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Cannot decode durable command", error);
        }
    }

    private String serialize(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Cannot encode durable connector event", error);
        }
    }
}
