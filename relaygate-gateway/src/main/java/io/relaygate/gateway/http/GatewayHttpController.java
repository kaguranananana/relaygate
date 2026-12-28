package io.relaygate.gateway.http;

import io.relaygate.gateway.auth.JwtTokenService;
import io.relaygate.gateway.buffer.RingBufferService;
import io.relaygate.gateway.core.MessageBus;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.netty.ChannelWriteSupport;
import io.relaygate.gateway.netty.ConnectionRegistry;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSFrameType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.UUID;

/**
 * HTTP ingest and operational endpoints for Control Plane publishing and quick token issuance.
 */
@RestController
@RequestMapping("/api/v1")
public class GatewayHttpController {

    private final MessageBus messageBus;
    private final JwtTokenService jwtTokenService;
    private final ConnectionRegistry connectionRegistry;
    private final SubscriptionRegistry subscriptionRegistry;
    private final RingBufferService ringBufferService;

    public GatewayHttpController(MessageBus messageBus,
                                 JwtTokenService jwtTokenService,
                                 ConnectionRegistry connectionRegistry,
                                 SubscriptionRegistry subscriptionRegistry,
                                 RingBufferService ringBufferService) {
        this.messageBus = messageBus;
        this.jwtTokenService = jwtTokenService;
        this.connectionRegistry = connectionRegistry;
        this.subscriptionRegistry = subscriptionRegistry;
        this.ringBufferService = ringBufferService;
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
                .ackRequired(req.ackRequired())
                .persist(req.persist())
                .payload(req.payload())
                .build();
        messageBus.publish(envelope);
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
        return Map.of(
                "activeConnections", connectionRegistry.activeConnectionCount(),
                "activeChannels", subscriptionRegistry.activeChannelCount(),
                "ringBufferStorage", ringBufferService.storageType(),
                "outboundAccepted", ChannelWriteSupport.acceptedTotal(),
                "outboundBackpressureDropped", ChannelWriteSupport.backpressureDroppedTotal()
        );
    }
}
