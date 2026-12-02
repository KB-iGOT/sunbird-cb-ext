package org.sunbird.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.cqfassessment.service.CQFAssessmentService;

import java.lang.reflect.Method;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CQFConsumerTest {

    @Mock
    private CQFAssessmentService cqfAssessmentService;

    private CQFConsumer cqfConsumer;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        cqfConsumer = new CQFConsumer();
        setField("mapper", new ObjectMapper());
        setField("cqfAssessmentService", cqfAssessmentService);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = CQFConsumer.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(cqfConsumer, value);
    }

    private void invokeProcessCQFPostPublish(String assessmentId) throws Exception {
        Method method = CQFConsumer.class.getDeclaredMethod("processCQFPostPublish", String.class);
        method.setAccessible(true);
        method.invoke(cqfConsumer, assessmentId);
    }

    @Test
    void processMessage_blankValue_doesNotDelegateToService() {
        ConsumerRecord<String, String> recordItem = new ConsumerRecord<>("topic", 0, 0, "key", "");

        cqfConsumer.processMessage(recordItem);

        verifyNoInteractions(cqfAssessmentService);
    }

    @Test
    void processMessage_nullValue_doesNotDelegateToService() {
        ConsumerRecord<String, String> recordItem = new ConsumerRecord<>("topic", 0, 0, "key", null);

        cqfConsumer.processMessage(recordItem);

        verifyNoInteractions(cqfAssessmentService);
    }

    @Test
    void processMessage_validValue_eventuallyDelegatesToServiceWithQuotesStripped() {
        ConsumerRecord<String, String> recordItem = new ConsumerRecord<>("topic", 0, 0, "key", "\"assess-123\"");

        cqfConsumer.processMessage(recordItem);

        verify(cqfAssessmentService, timeout(2000)).processCQFPostPublish("assess-123");
    }

    @Test
    void processMessage_valueAccessThrows_isCaughtAndLogged() {
        @SuppressWarnings("unchecked")
        ConsumerRecord<String, String> recordItem = mock(ConsumerRecord.class);
        when(recordItem.value()).thenThrow(new RuntimeException("boom"));

        cqfConsumer.processMessage(recordItem);

        verifyNoInteractions(cqfAssessmentService);
    }

    @Test
    void processCQFPostPublish_success_delegatesWithQuotesRemoved() throws Exception {
        invokeProcessCQFPostPublish("\"assess-999\"");

        verify(cqfAssessmentService).processCQFPostPublish("assess-999");
    }

    @Test
    void processCQFPostPublish_serviceThrows_isCaughtAndLogged() throws Exception {
        doThrow(new RuntimeException("service failure")).when(cqfAssessmentService).processCQFPostPublish(anyString());

        invokeProcessCQFPostPublish("\"assess-err\"");

        verify(cqfAssessmentService).processCQFPostPublish("assess-err");
    }
}
