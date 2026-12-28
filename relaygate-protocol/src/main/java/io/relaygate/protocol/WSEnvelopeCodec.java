package io.relaygate.protocol;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Thread-safe JSON codec for {@link WSEnvelope}.
 */
public final class WSEnvelopeCodec {

    private final ObjectMapper objectMapper;

    public WSEnvelopeCodec() {
        this(new ObjectMapper());
    }

    public WSEnvelopeCodec(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public String encode(WSEnvelope envelope) {
        try {
            return objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException e) {
            throw GatewayTransportException.internal("failed to encode WSEnvelope", e);
        }
    }

    public WSEnvelope decode(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            throw GatewayTransportException.invalidFrame("empty frame");
        }
        try {
            WSEnvelope envelope = objectMapper.readValue(rawJson, WSEnvelope.class);
            if (envelope.getFrameType() == null) {
                throw GatewayTransportException.invalidFrame("frameType is required");
            }
            return envelope;
        } catch (GatewayTransportException e) {
            throw e;
        } catch (Exception e) {
            throw GatewayTransportException.invalidFrame("malformed JSON frame: " + e.getMessage());
        }
    }
}
