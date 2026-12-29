package dev.zelkru.relay.streams;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Map;

/**
 * Publishes newly-created deliveries to Redis so the consumer can dispatch them immediately,
 * instead of waiting for the next scheduled DB poll. Retries still go through the poller,
 * since they're inherently delayed work that a plain stream isn't a good fit for.
 */
@Component
public class DeliveryStreamPublisher {

    private static final Logger log = LoggerFactory.getLogger(DeliveryStreamPublisher.class);

    private final StringRedisTemplate redisTemplate;
    private final String streamKey;

    public DeliveryStreamPublisher(StringRedisTemplate redisTemplate,
                                    @Value("${relay.streams.delivery-stream-key}") String streamKey) {
        this.redisTemplate = redisTemplate;
        this.streamKey = streamKey;
    }

    /**
     * Inside a transaction, waits for the commit: the consumer reads on its own connection and
     * would not find a delivery that is still uncommitted.
     */
    public void publish(Long deliveryId) {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            send(deliveryId);
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                send(deliveryId);
            }
        });
    }

    private void send(Long deliveryId) {
        try {
            redisTemplate.opsForStream().add(streamKey, Map.of("deliveryId", deliveryId.toString()));
        } catch (RuntimeException e) {
            // the delivery is already stored, so the scheduled poller still picks it up
            log.warn("Could not publish delivery {} to the stream: {}", deliveryId, e.getMessage());
        }
    }
}
