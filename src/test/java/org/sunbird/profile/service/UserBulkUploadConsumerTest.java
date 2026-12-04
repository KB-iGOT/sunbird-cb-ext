package org.sunbird.profile.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserBulkUploadConsumerTest {

    @Mock
    private UserBulkUploadService userBulkUploadService;

    @Mock
    private ConsumerRecord<String, String> consumerRecord;

    private UserBulkUploadConsumer consumer;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        consumer = new UserBulkUploadConsumer(userBulkUploadService);
    }

    @Test
    void processUserBulkUploadMessage_validMessageInvokesServiceAsynchronously() {
        when(consumerRecord.value()).thenReturn("{\"identifier\":\"id1\"}");

        consumer.processUserBulkUploadMessage(consumerRecord);

        verify(userBulkUploadService, timeout(2000)).initiateUserBulkUploadProcess(eq("{\"identifier\":\"id1\"}"));
    }

    @Test
    void processUserBulkUploadMessage_blankMessageDoesNotInvokeService() {
        when(consumerRecord.value()).thenReturn("   ");

        consumer.processUserBulkUploadMessage(consumerRecord);

        verify(userBulkUploadService, never()).initiateUserBulkUploadProcess(eq("   "));
    }

    @Test
    void processUserBulkUploadMessage_nullMessageDoesNotInvokeService() {
        when(consumerRecord.value()).thenReturn(null);

        assertDoesNotThrow(() -> consumer.processUserBulkUploadMessage(consumerRecord));

        verify(userBulkUploadService, never()).initiateUserBulkUploadProcess(null);
    }

    @Test
    void processUserBulkUploadMessage_exceptionWhileReadingValueIsCaught() {
        when(consumerRecord.value()).thenReturn("first-read").thenThrow(new RuntimeException("boom"));

        assertDoesNotThrow(() -> consumer.processUserBulkUploadMessage(consumerRecord));
    }
}
