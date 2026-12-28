package io.relaygate.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

import java.util.Arrays;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Transport-layer WebSocket frame types shared across UI clients and Agent Daemons.
 */
public enum WSFrameType {
    AUTH("auth"),
    AUTH_OK("auth_ok"),
    PING("ping"),
    PONG("pong"),
    SUBSCRIBE("subscribe"),
    SUBSCRIBED("subscribed"),
    UNSUBSCRIBE("unsubscribe"),
    UNSUBSCRIBED("unsubscribed"),
    DATA("data"),
    ACK("ack"),
    CAUGHT_UP("caught_up"),
    RECONNECT("reconnect"),
    ERROR("error");

    private static final Map<String, WSFrameType> BY_WIRE = Arrays.stream(values())
            .collect(Collectors.toUnmodifiableMap(WSFrameType::wireName, Function.identity()));

    private final String wireName;

    WSFrameType(String wireName) {
        this.wireName = wireName;
    }

    @JsonValue
    public String wireName() {
        return wireName;
    }

    @JsonCreator
    public static WSFrameType fromWire(String wire) {
        if (wire == null) {
            return null;
        }
        WSFrameType type = BY_WIRE.get(wire.toLowerCase());
        if (type == null) {
            throw GatewayTransportException.invalidFrame("unsupported frameType: " + wire);
        }
        return type;
    }
}
