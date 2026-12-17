package io.atlas.platform.runtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.WorkerRoute;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;

/** PostgreSQL is authoritative. Authorization always runs inside the intake transaction. */
public final class TargetRegistry {
    private final JdbcTemplate jdbc;
    private final WorkerRoute route;
    private final NativeAdapter<?> adapter;
    private final ObjectMapper mapper = ContractJson.mapper();

    TargetRegistry(JdbcTemplate jdbc, WorkerRoute route, NativeAdapter<?> adapter) {
        this.jdbc = jdbc;
        this.route = route;
        this.adapter = adapter;
    }

    private void validate(AuthorizedTarget target) {
        if (!route.workerId().equals(target.workerId()) || route.routeVersion() != target.routeVersion()
                || !route.jobType().equals(target.jobType())) {
            throw new IllegalArgumentException("INVALID_REGISTRY_ROUTE");
        }
        adapter.validateTarget(target);
    }

    /** Privileged provisioning operation. Replaying an identical active registration is safe. */
    public void register(AuthorizedTarget target) {
        validate(target);
        int inserted = jdbc.update("""
                INSERT INTO target_registry (binding) VALUES (?::jsonb) ON CONFLICT DO NOTHING
                """, mapper.valueToTree(target).toString());
        if (inserted == 0 && !target.equals(active(target.tenantId(), target.targetRef(), target.targetVersion()))) {
            throw new IllegalArgumentException("CONFLICTING_TARGET_VERSION");
        }
    }

    private AuthorizedTarget parse(String json) {
        try {
            return mapper.readValue(json, AuthorizedTarget.class);
        } catch (JsonProcessingException invalid) {
            throw new IllegalArgumentException("INVALID_REGISTERED_TARGET");
        }
    }

    private void verifyLegacyVersion(AuthorizedTarget target, String fingerprint) {
        if (fingerprint == null) return;
        ObjectNode snapshot = mapper.valueToTree(target);
        var applications = snapshot.putArray("applicationIds");
        target.applicationIds().stream().sorted().forEach(applications::add);
        if (!fingerprint.equals(ContractJson.fingerprint(mapper, snapshot))) {
            throw new IllegalArgumentException("CONFLICTING_TARGET_VERSION");
        }
    }

    private AuthorizedTarget active(String tenant, String ref, int version) {
        return jdbc.query("""
                SELECT r.binding, legacy.fingerprint FROM target_registry r
                LEFT JOIN native_target_version legacy USING (tenant_id, target_ref, target_version)
                WHERE tenant_id = ? AND target_ref = ? AND target_version = ? AND r.status = 'ACTIVE'
                FOR SHARE OF r
                """, (row, index) -> {
                    var target = parse(row.getString(1));
                    verifyLegacyVersion(target, row.getString(2));
                    return target;
                }, tenant, ref, version)
                .stream().findFirst().orElseThrow(() -> new IllegalArgumentException("UNAUTHORIZED_TARGET_BINDING"));
    }

    AuthorizedTarget resolve(ExecutionCommand command) {
        var target = active(command.tenantId(), command.targetRef(), command.targetVersion());
        if (!target.authorizes(command)) {
            throw new IllegalArgumentException("UNAUTHORIZED_TARGET_BINDING");
        }
        validate(target);
        if (command.requestsExecution()) {
            adapter.parameters(target, command.parameters());
        }
        return target;
    }

    public Optional<AuthorizedTarget> eventTarget(String queue, UUID id, boolean receipt) {
        String predicate = receipt ? "native_id = ? AND native_identity_json IS NOT NULL" : "correlation_token = ?";
        var targets = jdbc.query("""
                SELECT target_json FROM attempt_intent
                WHERE target_json::jsonb->'configuration'->>'eventQueueArn' = ? AND
                """ + predicate + " LIMIT 2", (row, index) -> parse(row.getString(1)),
                queue, receipt ? id.toString() : id);
        if (targets.size() > 1) throw new IllegalArgumentException("AMBIGUOUS_EVENT_RECEIPT");
        return targets.stream().findFirst();
    }

    /** Keep collecting evidence for previously dispatched work even after a disable. */
    public List<AuthorizedTarget> eventTargets() {
        return jdbc.query("""
                SELECT DISTINCT ON (target_json::jsonb->'configuration'->>'eventQueueArn') target_json
                FROM attempt_intent
                WHERE target_json IS NOT NULL AND state IN ('DISPATCHING','SUBMITTED','RUNNING','UNKNOWN')
                  AND target_json::jsonb->>'workerId' = ?
                  AND target_json::jsonb->'configuration'->>'eventQueueArn' IS NOT NULL
                ORDER BY target_json::jsonb->'configuration'->>'eventQueueArn', id DESC
                """, (row, index) -> parse(row.getString(1)), route.workerId());
    }
}
