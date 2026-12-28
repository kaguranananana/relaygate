package io.relaygate.protocol;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ChannelNameAndCodecTest {

    private final WSEnvelopeCodec codec = new WSEnvelopeCodec();

    @Test
    void parseValidChannelsAndHashTag() {
        ChannelName session = ChannelName.parse("session:abc-123");
        assertThat(session.namespace()).isEqualTo(ChannelNamespace.SESSION);
        assertThat(session.resourceId()).isEqualTo("abc-123");
        assertThat(session.persistByDefault()).isTrue();
        assertThat(session.hashTaggedKey("rg:route:")).isEqualTo("rg:route:{session:abc-123}");

        ChannelName ephemeral = ChannelName.of(ChannelNamespace.EPHEMERAL, "reply-1");
        assertThat(ephemeral.persistByDefault()).isFalse();
        assertThat(ephemeral.value()).isEqualTo("ephemeral:reply-1");
    }

    @Test
    void rejectBracesWhitespaceAndInvalidNamespaces() {
        assertThatThrownBy(() -> ChannelName.parse("session:abc{1}"))
                .isInstanceOf(GatewayTransportException.class)
                .hasMessageContaining("hash tag");
        assertThatThrownBy(() -> ChannelName.parse("session:abc}1"))
                .isInstanceOf(GatewayTransportException.class);
        assertThatThrownBy(() -> ChannelName.parse("unknown:123"))
                .isInstanceOf(GatewayTransportException.class);
        assertThatThrownBy(() -> ChannelName.parse("session:with space"))
                .isInstanceOf(GatewayTransportException.class);
        assertThatThrownBy(() -> ChannelName.parse("session:"))
                .isInstanceOf(GatewayTransportException.class);
    }

    @Test
    void roundTripEnvelopeCodecPreservesTransportFieldsAndPayload() {
        WSEnvelope input = WSEnvelope.builder(WSFrameType.DATA)
                .id("msg-42")
                .channel(ChannelName.of(ChannelNamespace.SESSION, "s1"))
                .seq(1001L)
                .ackRequired(true)
                .payload(Map.of("delta", "hello agent"))
                .build();

        String json = codec.encode(input);
        WSEnvelope decoded = codec.decode(json);

        assertThat(decoded.getFrameType()).isEqualTo(WSFrameType.DATA);
        assertThat(decoded.getId()).isEqualTo("msg-42");
        assertThat(decoded.getChannel()).isEqualTo("session:s1");
        assertThat(decoded.getSeq()).isEqualTo(1001L);
        assertThat(decoded.isAckRequired()).isTrue();
        assertThat(decoded.getPayload()).isEqualTo(Map.of("delta", "hello agent"));
    }
}
