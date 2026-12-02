package org.sunbird.org.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.Collections;
import java.util.List;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrgDesignationBulkUploadConsumerTest {

    @Mock
    private OrgDesignationMappingService orgDesignationMappingService;

    private OrgDesignationBulkUploadConsumer consumer;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        consumer = new OrgDesignationBulkUploadConsumer();
        setField("orgDesignationMappingService", orgDesignationMappingService);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = OrgDesignationBulkUploadConsumer.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(consumer, value);
    }

    @SuppressWarnings("unchecked")
    private ConsumerRecord<String, String> mockRecord(String value) {
        ConsumerRecord<String, String> record = mock(ConsumerRecord.class);
        when(record.value()).thenReturn(value);
        return record;
    }

    @Test
    void init_setsStaticInstance() {
        consumer.init();
        org.junit.jupiter.api.Assertions.assertNotNull(OrgDesignationBulkUploadConsumer.getInstance());
    }

    @Test
    void processMessage_validValue_triggersAsyncProcessing() {
        ConsumerRecord<String, String> record = mockRecord("{\"key\":\"value\"}");

        consumer.processOrgDesignationBulkUploadMessage(record);

        verify(orgDesignationMappingService, timeout(2000).times(1))
                .initiateOrgDesignationBulkUploadProcess(anyString());
    }

    @Test
    void processMessage_blankValue_doesNotInvokeService() {
        ConsumerRecord<String, String> record = mockRecord("   ");

        consumer.processOrgDesignationBulkUploadMessage(record);

        verifyNoInteractions(orgDesignationMappingService);
    }

    @Test
    void processMessage_nullValue_doesNotInvokeService() {
        ConsumerRecord<String, String> record = mockRecord(null);

        consumer.processOrgDesignationBulkUploadMessage(record);

        verifyNoInteractions(orgDesignationMappingService);
    }

    @Test
    void shutdownHook_withBufferedMessage_processesAndClearsBuffer() throws Exception {
        java.lang.reflect.Field bufferField = OrgDesignationBulkUploadConsumer.class.getDeclaredField("messageBuffer");
        bufferField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<String> buffer = (List<String>) bufferField.get(consumer);
        buffer.add("buffered-message");

        consumer.shutdownHook();

        verify(orgDesignationMappingService, timeout(2000).times(1))
                .updateDBStatusAtShutDown("buffered-message");
        org.junit.jupiter.api.Assertions.assertTrue(buffer.isEmpty());
    }

    @Test
    void shutdownHook_whenServiceThrows_isCaughtSilently() throws Exception {
        java.lang.reflect.Field bufferField = OrgDesignationBulkUploadConsumer.class.getDeclaredField("messageBuffer");
        bufferField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<String> buffer = (List<String>) bufferField.get(consumer);
        buffer.add("bad-message");

        doThrow(new RuntimeException("db down")).when(orgDesignationMappingService).updateDBStatusAtShutDown("bad-message");

        consumer.shutdownHook();

        verify(orgDesignationMappingService, timeout(2000).times(1))
                .updateDBStatusAtShutDown("bad-message");
        org.junit.jupiter.api.Assertions.assertTrue(buffer.isEmpty());
    }

    @Test
    void shutdownHook_withEmptyBuffer_doesNothing() {
        consumer.shutdownHook();
        verifyNoInteractions(orgDesignationMappingService);
    }
}
