package io.relaygate.gateway.core;

import io.relaygate.protocol.WSEnvelope;

import java.util.List;

/**
 * Abstraction for delivering a routed envelope to local target connectors.
 */
public interface MessageDeliveryService {

    /**
     * Pushes the envelope to each active local connector.
     *
     * @return number of connectors that accepted the outbound frame
     */
    int deliver(WSEnvelope envelope, List<String> connectorIds);
}
