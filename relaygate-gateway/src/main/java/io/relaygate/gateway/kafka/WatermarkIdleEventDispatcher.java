package io.relaygate.gateway.kafka;

import org.springframework.context.ApplicationListener;
import org.springframework.kafka.event.ListenerContainerIdleEvent;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Routes Spring Kafka {@link ListenerContainerIdleEvent}s synchronously on the Kafka consumer
 * poll thread to the matching container's {@link WatermarkCommitCoordinator}.
 */
public class WatermarkIdleEventDispatcher implements ApplicationListener<ListenerContainerIdleEvent> {

    private final List<Binding> bindings = new CopyOnWriteArrayList<>();

    public void register(AbstractMessageListenerContainer<?, ?> container,
                         WatermarkCommitCoordinator coordinator) {
        if (container != null && coordinator != null) {
            bindings.add(new Binding(container, coordinator));
        }
    }

    @Override
    public void onApplicationEvent(ListenerContainerIdleEvent event) {
        if (event == null) {
            return;
        }
        AbstractMessageListenerContainer<?, ?> container =
                event.getContainer(AbstractMessageListenerContainer.class);
        for (Binding binding : bindings) {
            if (binding.container == container) {
                binding.coordinator.onIdle(event.getConsumer(), event.getTopicPartitions());
                return;
            }
        }
    }

    private record Binding(AbstractMessageListenerContainer<?, ?> container,
                           WatermarkCommitCoordinator coordinator) {
    }
}
