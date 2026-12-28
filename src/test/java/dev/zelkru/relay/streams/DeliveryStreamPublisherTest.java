package dev.zelkru.relay.streams;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class DeliveryStreamPublisherTest {

    private final StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);

    @SuppressWarnings("unchecked")
    private final StreamOperations<String, Object, Object> streams = mock(StreamOperations.class);

    private final DeliveryStreamPublisher publisher = new DeliveryStreamPublisher(redisTemplate, "stream");

    @AfterEach
    void clearSynchronization() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    void waitsForTheCommitBeforePublishing() {
        when(redisTemplate.opsForStream()).thenReturn(streams);
        TransactionSynchronizationManager.initSynchronization();

        publisher.publish(7L);
        verifyNoInteractions(streams);

        TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
        verify(streams).add("stream", Map.of("deliveryId", "7"));
    }

    @Test
    void publishesRightAwayOutsideATransaction() {
        when(redisTemplate.opsForStream()).thenReturn(streams);

        publisher.publish(7L);

        verify(streams).add("stream", Map.of("deliveryId", "7"));
    }
}
