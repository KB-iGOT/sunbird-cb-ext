package org.sunbird.assessment.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.HashMap;
import java.util.Map;

import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

class AssessmentAsyncSubmitConsumerTest {

    @Mock private AssessmentServiceV4 assessmentServiceV4;

    private AssessmentAsyncSubmitConsumer consumer;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        consumer = new AssessmentAsyncSubmitConsumer();
        setField("assessmentServiceV4", assessmentServiceV4);
        setField("mapper", new ObjectMapper());
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = AssessmentAsyncSubmitConsumer.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(consumer, value);
    }

    private ConsumerRecord<String, String> buildRecord(String value) {
        return new ConsumerRecord<>("topic", 0, 0L, System.currentTimeMillis(), TimestampType.CREATE_TIME,
                0L, 0, 0, "key", value);
    }

    @Test
    void processMessage_validJson_delegatesToAssessmentServiceV4() throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put("assessmentId", "id1");
        String json = new ObjectMapper().writeValueAsString(payload);

        consumer.processMessage(buildRecord(json));

        verify(assessmentServiceV4).handleAssessmentSubmitRequest(anyMap(), eq(false), isNull());
    }

    @Test
    void processMessage_invalidJson_doesNotThrowAndSkipsDelegate() {
        consumer.processMessage(buildRecord("{not-valid-json"));

        verify(assessmentServiceV4, never()).handleAssessmentSubmitRequest(anyMap(), anyBoolean(), isNull());
    }

    @Test
    void processMessage_delegateThrows_isCaughtSilently() throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put("assessmentId", "id1");
        String json = new ObjectMapper().writeValueAsString(payload);
        doThrow(new RuntimeException("downstream failure"))
                .when(assessmentServiceV4).handleAssessmentSubmitRequest(anyMap(), eq(false), isNull());

        consumer.processMessage(buildRecord(json));

        verify(assessmentServiceV4).handleAssessmentSubmitRequest(anyMap(), eq(false), isNull());
    }
}
