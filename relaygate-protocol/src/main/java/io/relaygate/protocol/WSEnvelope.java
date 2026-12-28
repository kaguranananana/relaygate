package io.relaygate.protocol;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.Map;

/**
 * Unified transport envelope shared by all WebSocket frames and internal Kafka messages.
 *
 * <p>RelayGate never interprets {@code payload}; it only inspects transport fields
 * ({@code frameType}, {@code id}, {@code channel}, {@code seq}, {@code lastSeq},
 * {@code ackRequired}, {@code ackId}, {@code persist}).</p>
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
public class WSEnvelope {

    private WSFrameType frameType;
    private String id;
    private String channel;
    private Long seq;
    private Long lastSeq;
    private Long serverTimestamp;
    private Boolean ackRequired;
    private String ackId;
    private Boolean persist;
    private String senderId;
    private Map<String, Object> meta;
    private Object payload;

    public WSEnvelope() {
    }

    private WSEnvelope(Builder builder) {
        this.frameType = builder.frameType;
        this.id = builder.id;
        this.channel = builder.channel;
        this.seq = builder.seq;
        this.lastSeq = builder.lastSeq;
        this.serverTimestamp = builder.serverTimestamp;
        this.ackRequired = builder.ackRequired;
        this.ackId = builder.ackId;
        this.persist = builder.persist;
        this.senderId = builder.senderId;
        this.meta = builder.meta;
        this.payload = builder.payload;
    }

    public static Builder builder(WSFrameType frameType) {
        return new Builder(frameType);
    }

    public WSFrameType getFrameType() {
        return frameType;
    }

    public void setFrameType(WSFrameType frameType) {
        this.frameType = frameType;
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getChannel() {
        return channel;
    }

    public void setChannel(String channel) {
        this.channel = channel;
    }

    public Long getSeq() {
        return seq;
    }

    public void setSeq(Long seq) {
        this.seq = seq;
    }

    public Long getLastSeq() {
        return lastSeq;
    }

    public void setLastSeq(Long lastSeq) {
        this.lastSeq = lastSeq;
    }

    public Long getServerTimestamp() {
        return serverTimestamp;
    }

    public void setServerTimestamp(Long serverTimestamp) {
        this.serverTimestamp = serverTimestamp;
    }

    public Boolean getAckRequired() {
        return ackRequired;
    }

    public void setAckRequired(Boolean ackRequired) {
        this.ackRequired = ackRequired;
    }

    public boolean isAckRequired() {
        return Boolean.TRUE.equals(ackRequired);
    }

    public String getAckId() {
        return ackId;
    }

    public void setAckId(String ackId) {
        this.ackId = ackId;
    }

    public Boolean getPersist() {
        return persist;
    }

    public void setPersist(Boolean persist) {
        this.persist = persist;
    }

    public boolean resolvePersist(ChannelName channelName) {
        return persist != null ? persist : channelName.persistByDefault();
    }

    public String getSenderId() {
        return senderId;
    }

    public void setSenderId(String senderId) {
        this.senderId = senderId;
    }

    public Map<String, Object> getMeta() {
        return meta;
    }

    public void setMeta(Map<String, Object> meta) {
        this.meta = meta;
    }

    public Object getPayload() {
        return payload;
    }

    public void setPayload(Object payload) {
        this.payload = payload;
    }

    public static final class Builder {
        private final WSFrameType frameType;
        private String id;
        private String channel;
        private Long seq;
        private Long lastSeq;
        private Long serverTimestamp;
        private Boolean ackRequired;
        private String ackId;
        private Boolean persist;
        private String senderId;
        private Map<String, Object> meta;
        private Object payload;

        private Builder(WSFrameType frameType) {
            this.frameType = frameType;
        }

        public Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder channel(String channel) {
            this.channel = channel;
            return this;
        }

        public Builder channel(ChannelName channel) {
            this.channel = channel.value();
            return this;
        }

        public Builder seq(Long seq) {
            this.seq = seq;
            return this;
        }

        public Builder lastSeq(Long lastSeq) {
            this.lastSeq = lastSeq;
            return this;
        }

        public Builder serverTimestamp(Long serverTimestamp) {
            this.serverTimestamp = serverTimestamp;
            return this;
        }

        public Builder ackRequired(Boolean ackRequired) {
            this.ackRequired = ackRequired;
            return this;
        }

        public Builder ackId(String ackId) {
            this.ackId = ackId;
            return this;
        }

        public Builder persist(Boolean persist) {
            this.persist = persist;
            return this;
        }

        public Builder senderId(String senderId) {
            this.senderId = senderId;
            return this;
        }

        public Builder meta(Map<String, Object> meta) {
            this.meta = meta;
            return this;
        }

        public Builder payload(Object payload) {
            this.payload = payload;
            return this;
        }

        public WSEnvelope build() {
            return new WSEnvelope(this);
        }
    }
}
