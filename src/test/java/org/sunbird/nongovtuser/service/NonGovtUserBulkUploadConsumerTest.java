package org.sunbird.nongovtuser.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class NonGovtUserBulkUploadConsumerTest {

    @Mock
    private NonGovtUserBulkUploadProcessingService nonGovtUserBulkUploadProcessingService;

    private NonGovtUserBulkUploadConsumer consumer;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        consumer = new NonGovtUserBulkUploadConsumer(nonGovtUserBulkUploadProcessingService);
    }

    @Test
    void processNonGovtUserBulkUploadMessage_validMessage_invokesProcessingService() {
        ConsumerRecord<String, String> consumerRecord =
                new ConsumerRecord<>("topic", 0, 0L, "org1", "{\"orgId\":\"org1\"}");

        consumer.processNonGovtUserBulkUploadMessage(consumerRecord);

        verify(nonGovtUserBulkUploadProcessingService, timeout(TimeUnit.SECONDS.toMillis(2)))
                .initiateNonGovtUserBulkUploadProcess(anyString());
    }

    @Test
    void processNonGovtUserBulkUploadMessage_blankMessage_doesNotInvokeProcessingService() {
        ConsumerRecord<String, String> consumerRecord =
                new ConsumerRecord<>("topic", 0, 0L, "org1", "");

        consumer.processNonGovtUserBulkUploadMessage(consumerRecord);

        verifyNoInteractions(nonGovtUserBulkUploadProcessingService);
    }
}
