package io.relaygate.gateway.http;

import io.relaygate.gateway.auth.JwtTokenService;
import io.relaygate.gateway.buffer.RingBufferService;
import io.relaygate.gateway.config.GatewayProperties;
import io.relaygate.gateway.core.MessageBus;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.netty.ChannelWriteSupport;
import io.relaygate.gateway.netty.ConnectionRegistry;
import io.relaygate.gateway.routing.TopicSlotClaimer;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.GatewayTransportException;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSFrameType;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * HTTP ingest and operational endpoints for Control Plane publishing, stats, and quick token issuance.
 */
@RestController
@RequestMapping("/api/v1")
public class GatewayHttpController {

    private final GatewayProperties properties;
    private final MessageBus messageBus;
    private final JwtTokenService jwtTokenService;
    private final ConnectionRegistry connectionRegistry;
    private final SubscriptionRegistry subscriptionRegistry;
    private final RingBufferService ringBufferService;
    private final ObjectProvider<TopicSlotClaimer> slotClaimerProvider;

    public GatewayHttpController(GatewayProperties properties,
                                 MessageBus messageBus,
                                 JwtTokenService jwtTokenService,
                                 ConnectionRegistry connectionRegistry,
                                 SubscriptionRegistry subscriptionRegistry,
                                 RingBufferService ringBufferService,
                                 ObjectProvider<TopicSlotClaimer> slotClaimerProvider) {
        this.properties = properties;
        this.messageBus = messageBus;
        this.jwtTokenService = jwtTokenService;
        this.connectionRegistry = connectionRegistry;
        this.subscriptionRegistry = subscriptionRegistry;
        this.ringBufferService = ringBufferService;
        this.slotClaimerProvider = slotClaimerProvider;
    }

    public record PublishHttpRequest(
            String id,
            String channel,
            Boolean ackRequired,
            Boolean persist,
            Object payload
    ) {
    }

    public record TokenRequest(String userId, String role, String deviceId) {
    }

    @PostMapping("/publish")
    public ResponseEntity<Map<String, Object>> publish(@RequestBody PublishHttpRequest req) {
        ChannelName channel = ChannelName.parse(req.channel());
        String msgId = (req.id() == null || req.id().isBlank()) ? "http-" + UUID.randomUUID() : req.id();
        WSEnvelope envelope = WSEnvelope.builder(WSFrameType.DATA)
                .id(msgId)
                .channel(channel)
                .serverTimestamp(System.currentTimeMillis())
                .ackRequired(req.ackRequired())
                .persist(req.persist())
                .payload(req.payload())
                .build();
        try {
            messageBus.publish(envelope).get(3, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RejectedExecutionException) {
                throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "gateway publish queue saturated", cause);
            }
            if (cause instanceof GatewayTransportException gte) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, gte.getMessage(), gte);
            }
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "failed to publish frame to message bus", cause);
        } catch (TimeoutException e) {
            throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT, "timed out publishing frame to message bus", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "interrupted while publishing frame", e);
        }
        return ResponseEntity.accepted().body(Map.of(
                "accepted", true,
                "id", msgId,
                "channel", channel.value()));
    }

    @PostMapping("/auth/token")
    public Map<String, String> issueToken(@RequestBody TokenRequest req) {
        String userId = (req.userId() == null || req.userId().isBlank()) ? "dev-user" : req.userId();
        String token = jwtTokenService.issueToken(userId, req.role(), req.deviceId());
        return Map.of("token", token, "userId", userId);
    }

    @GetMapping("/stats")
    public Map<String, Object> stats() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("instanceId", properties.getInstanceId());
        result.put("busMode", properties.getBusMode());
        TopicSlotClaimer claimer = slotClaimerProvider.getIfAvailable();
        result.put("claimedTopic", claimer != null ? claimer.claimedTopic() : null);
        result.put("slotLeaseHealthy", claimer != null && claimer.isLeaseHealthy());
        result.put("activeConnections", connectionRegistry.activeConnectionCount());
        result.put("activeChannels", subscriptionRegistry.activeChannelCount());
        result.put("ringBufferStorage", ringBufferService.storageType());
        result.put("outboundAccepted", ChannelWriteSupport.acceptedTotal());
        result.put("outboundBackpressureDropped", ChannelWriteSupport.backpressureDroppedTotal());
        return result;
    }
}
