package io.atlas.aws.events;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import io.atlas.aws.auth.AwsSignedTransport;
import io.atlas.aws.auth.AwsTargetClients;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.NativeEvent;
import io.atlas.platform.contracts.NativeEventDecoder;
import io.atlas.platform.runtime.NativeEventIngress;
import io.atlas.platform.runtime.TargetRegistry;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

/** Pulls directly from registered AWS queues. Queue IAM and TLS authenticate the delivery path. */
public final class SqsEventPoller {
    private static final int MAX_BODY = 256 * 1024;
    private final TargetRegistry registry;
    private List<Queue> queues = List.of();
    private long refreshAt;
    private final NativeEventDecoder decoder;
    private final NativeEventIngress ingress;
    private final AwsTargetClients clients;
    private final AwsSignedTransport transport;
    private final com.fasterxml.jackson.databind.ObjectMapper mapper = ContractJson.mapper();
    private int cursor;

    public SqsEventPoller(TargetRegistry registry, NativeEventDecoder decoder, NativeEventIngress ingress,
            AwsTargetClients clients, AwsSignedTransport transport) {
        this.decoder = decoder;
        this.ingress = ingress;
        this.clients = clients;
        this.transport = transport;
        this.registry = registry;
    }

    private void refreshQueues() {
        var configured = new ArrayList<Queue>();
        for (var target : registry.eventTargets()) {
            decoder.source(target).ifPresent(arn -> configured.add(Queue.of(arn, target)));
        }
        queues = List.copyOf(configured);
        if (cursor >= queues.size()) cursor = 0;
        refreshAt = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    }

    @Scheduled(fixedDelayString = "${atlas.native.event-poll-delay-ms:500}",
            initialDelayString = "${atlas.native.event-initial-delay-ms:0}")
    public void poll() {
        if (refreshAt == 0 || System.nanoTime() - refreshAt >= 0) refreshQueues();
        if (queues.isEmpty()) {
            return;
        }
        var queue = queues.get(cursor);
        cursor = (cursor + 1) % queues.size();
        try {
            drain(queue);
        } catch (IOException | AwsTargetClients.CredentialUnavailable | IllegalArgumentException unavailable) {
            LoggerFactory.getLogger(SqsEventPoller.class).warn("Registered event queue unavailable ({})",
                    unavailable.getClass().getSimpleName());
        }
    }

    private void drain(Queue queue) throws IOException {
        var target = queue.target();
        var credentials = clients.credentials(target, queue.policy());
        var received = mapper.createObjectNode().put("QueueUrl", queue.url())
                .put("MaxNumberOfMessages", 4).put("WaitTimeSeconds", 1).put("VisibilityTimeout", 45);
        received.putArray("MessageSystemAttributeNames").add("ApproximateReceiveCount");
        var result = transport.post("sqs", target.region(), queue.endpoint(), headers("ReceiveMessage"),
                mapper.writeValueAsBytes(received), credentials, Duration.ofSeconds(5), 4 * MAX_BODY + 65_536);
        if (result.status() != 200 || result.truncated()) {
            throw new IOException("EVENT_QUEUE_RECEIVE_UNAVAILABLE");
        }
        var delete = mapper.createObjectNode().put("QueueUrl", queue.url());
        var entries = delete.putArray("Entries");
        JsonNode messages = mapper.readTree(result.body()).path("Messages");
        int index = 0;
        for (JsonNode message : messages) {
            String body = message.path("Body").textValue();
            String handle = message.path("ReceiptHandle").textValue();
            if (handle == null || handle.isBlank()) {
                continue;
            }
            try {
                accept(queue, body);
            } catch (EventBridgeDecoder.RetryDelivery pending) {
                // Leave the message on SQS if it raced the receipt commit or plugin evidence.
                if (message.path("Attributes").path("ApproximateReceiveCount").asInt(5) < 5) continue;
                ingress.reject(queue.arn(), ContractJson.digest(body));
            }
            entries.addObject().put("Id", Integer.toString(index++)).put("ReceiptHandle", handle);
        }
        if (!entries.isEmpty()) {
            var deleted = transport.post("sqs", target.region(), queue.endpoint(), headers("DeleteMessageBatch"),
                    mapper.writeValueAsBytes(delete), credentials, Duration.ofSeconds(5), 32 * 1024);
            if (deleted.status() != 200 || deleted.truncated()
                    || !mapper.readTree(deleted.body()).path("Failed").isEmpty()) {
                throw new IOException("EVENT_QUEUE_ACK_UNAVAILABLE");
            }
        }
    }

    private void accept(Queue queue, String body) {
        NativeEvent event;
        AuthorizedTarget target;
        try {
            if (body == null || body.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MAX_BODY) {
                throw new IllegalArgumentException("EVENT_SIZE");
            }
            JsonNode payload = mapper.readTree(body);
            // Different versions may share a queue. Resolve the original snapshot before
            // any adapter verification (including the SSM plugin read).
            String token = payload.at("/requestPayload/_atlas/token").asText(payload.at("/_atlas/token").textValue());
            JsonNode detail = payload.path("detail");
            String id = decoder instanceof EventBridgeDecoder
                    ? detail.path("jobId").asText(detail.path("command-id").textValue()) : token;
            if (id == null || !id.matches("[a-fA-F0-9-]{36}")) throw new IllegalArgumentException("INVALID_EVENT_ID");
            target = registry.eventTarget(queue.arn(), java.util.UUID.fromString(id), decoder instanceof EventBridgeDecoder)
                    .orElseThrow(EventBridgeDecoder.RetryDelivery::new);
            event = decoder.decode(target, payload);
        } catch (JsonProcessingException | IllegalArgumentException invalid) {
            ingress.reject(queue.arn(), ContractJson.digest(java.util.Objects.toString(body, "")));
            return;
        }
        ingress.accept(target, queue.arn(), event);
    }

    private Map<String, String> headers(String action) {
        return Map.of("Content-Type", "application/x-amz-json-1.0", "X-Amz-Target", "AmazonSQS." + action);
    }

    public static void validateQueue(AuthorizedTarget target, String arn) {
        String prefix = "arn:" + target.partition() + ":sqs:" + target.region() + ":" + target.accountId() + ":";
        if (!arn.startsWith(prefix) || !arn.substring(prefix.length()).matches("[A-Za-z0-9_-]{1,80}")) {
            throw new IllegalArgumentException("INVALID_NATIVE_QUEUE_SCOPE");
        }
    }

    private record Queue(String arn, AuthorizedTarget target, URI endpoint, String url, String policy) {
        private static Queue of(String arn, AuthorizedTarget target) {
            validateQueue(target, arn);
            var endpoint = URI.create("https://" + AwsSignedTransport.hostname("sqs", target.region(), target.partition()));
            String name = arn.substring(arn.lastIndexOf(':') + 1);
            String policy = """
                    {"Version":"2012-10-17","Statement":[{"Effect":"Allow",
                    "Action":["sqs:ReceiveMessage","sqs:DeleteMessage"],"Resource":"%s"}]}
                    """.formatted(arn);
            return new Queue(arn, target, endpoint, endpoint + "/" + target.accountId() + "/" + name, policy);
        }
    }
}
