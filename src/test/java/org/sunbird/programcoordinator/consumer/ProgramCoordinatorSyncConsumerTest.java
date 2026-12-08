package org.sunbird.programcoordinator.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

class ProgramCoordinatorSyncConsumerTest {

    @Mock
    private ProgramCoordinatorSyncService syncService;

    private ObjectMapper objectMapper;

    private ProgramCoordinatorSyncConsumer consumer;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        objectMapper = new ObjectMapper();
        consumer = new ProgramCoordinatorSyncConsumer(syncService, objectMapper);
    }

    @Test
    void processProgramCoordinatorSyncMessage_validMessage_invokesSyncService() {
        Map<String, Object> event = new HashMap<>();
        event.put("userIds", Arrays.asList("u1", "u2"));
        ConsumerRecord<String, String> consumerRecord =
                new ConsumerRecord<>("topic", 0, 0L, "key", toJson(event));

        consumer.processProgramCoordinatorSyncMessage(consumerRecord);

        verify(syncService, timeout(TimeUnit.SECONDS.toMillis(2))).syncUserProgramLookup(any());
    }

    @Test
    void processProgramCoordinatorSyncMessage_blankMessage_doesNotInvokeSyncService() {
        ConsumerRecord<String, String> consumerRecord =
                new ConsumerRecord<>("topic", 0, 0L, "key", "");

        consumer.processProgramCoordinatorSyncMessage(consumerRecord);

        verify(syncService, never()).syncUserProgramLookup(any());
    }

    @Test
    void processProgramCoordinatorSyncMessage_emptyUserIds_doesNotInvokeSyncService() {
        Map<String, Object> event = new HashMap<>();
        event.put("userIds", Arrays.asList());
        ConsumerRecord<String, String> consumerRecord =
                new ConsumerRecord<>("topic", 0, 0L, "key", toJson(event));

        consumer.processProgramCoordinatorSyncMessage(consumerRecord);

        verify(syncService, never()).syncUserProgramLookup(any());
    }

    @Test
    void processProgramCoordinatorSyncMessage_invalidJson_isHandledGracefully() {
        ConsumerRecord<String, String> consumerRecord =
                new ConsumerRecord<>("topic", 0, 0L, "key", "not-json");

        consumer.processProgramCoordinatorSyncMessage(consumerRecord);

        verify(syncService, never()).syncUserProgramLookup(any());
    }

    private String toJson(Map<String, Object> event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
