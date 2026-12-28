package io.relaygate.gateway.core;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Key-affinity striped executor guaranteeing strict FIFO serial execution per channel
 * while running distinct channels concurrently across stripes.
 */
public class ChannelAffinityExecutor implements AutoCloseable {

    private final ThreadPoolExecutor[] stripes;
    private final String poolName;

    public ChannelAffinityExecutor(String poolName, int stripeCount, int queueCapacity) {
        if (stripeCount <= 0) {
            throw new IllegalArgumentException("stripeCount must be positive");
        }
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity must be positive");
        }
        this.poolName = poolName;
        this.stripes = new ThreadPoolExecutor[stripeCount];
        AtomicInteger idx = new AtomicInteger();
        for (int i = 0; i < stripeCount; i++) {
            int stripeIndex = idx.getAndIncrement();
            this.stripes[i] = new ThreadPoolExecutor(
                    1,
                    1,
                    0L,
                    TimeUnit.MILLISECONDS,
                    new ArrayBlockingQueue<>(queueCapacity),
                    r -> {
                        Thread t = new Thread(r, poolName + "-" + stripeIndex);
                        t.setDaemon(true);
                        return t;
                    },
                    new ThreadPoolExecutor.AbortPolicy()
            );
        }
    }

    public void execute(String channelKey, Runnable task) {
        int index = Math.floorMod(channelKey == null ? 0 : channelKey.hashCode(), stripes.length);
        try {
            stripes[index].execute(task);
        } catch (RejectedExecutionException e) {
            throw new RejectedExecutionException(
                    "channel affinity pool saturated: pool=" + poolName + " stripe=" + index + " key=" + channelKey, e);
        }
    }

    public int totalQueuedTasks() {
        int sum = 0;
        for (ThreadPoolExecutor stripe : stripes) {
            sum += stripe.getQueue().size();
        }
        return sum;
    }

    public int stripeCount() {
        return stripes.length;
    }

    @Override
    public void close() {
        for (ExecutorService stripe : stripes) {
            stripe.shutdown();
        }
        for (ExecutorService stripe : stripes) {
            try {
                if (!stripe.awaitTermination(5, TimeUnit.SECONDS)) {
                    stripe.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                stripe.shutdownNow();
            }
        }
    }
}
