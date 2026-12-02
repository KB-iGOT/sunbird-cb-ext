package org.sunbird.org.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrgDesignationCompetencyBulkUploadConsumerTest {

    @Mock
    private OrgDesignationCompetencyMappingService orgDesignationCompetencyMappingService;

    private OrgDesignationCompetencyBulkUploadConsumer consumer;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        consumer = new OrgDesignationCompetencyBulkUploadConsumer();
        java.lang.reflect.Field field = OrgDesignationCompetencyBulkUploadConsumer.class
                .getDeclaredField("orgDesignationCompetencyMappingService");
        field.setAccessible(true);
        field.set(consumer, orgDesignationCompetencyMappingService);
    }

    @SuppressWarnings("unchecked")
    private ConsumerRecord<String, String> mockRecord(String value) {
        ConsumerRecord<String, String> record = mock(ConsumerRecord.class);
        when(record.value()).thenReturn(value);
        return record;
    }

    @Test
    void processMessage_validValue_triggersAsyncProcessing() {
        ConsumerRecord<String, String> record = mockRecord("{\"key\":\"value\"}");

        consumer.processOrgDesignationCompetencyBulkUploadMessage(record);

        verify(orgDesignationCompetencyMappingService, timeout(2000).times(1))
                .initiateCompetencyDesignationBulkUploadProcess(anyString());
    }

    @Test
    void processMessage_blankValue_doesNotInvokeService() {
        ConsumerRecord<String, String> record = mockRecord("   ");

        consumer.processOrgDesignationCompetencyBulkUploadMessage(record);

        verifyNoInteractions(orgDesignationCompetencyMappingService);
    }

    @Test
    void processMessage_nullValue_doesNotInvokeService() {
        ConsumerRecord<String, String> record = mockRecord(null);

        consumer.processOrgDesignationCompetencyBulkUploadMessage(record);

        verifyNoInteractions(orgDesignationCompetencyMappingService);
    }
}
