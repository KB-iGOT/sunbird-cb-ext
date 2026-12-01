package org.sunbird.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.server.ResponseStatusException;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaProducerTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @Mock
    private ObjectMapper objectMapper;

    private KafkaProducer kafkaProducer;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        kafkaProducer = new KafkaProducer();
        setField("kafkaTemplate", kafkaTemplate);
        setField("objectMapper", objectMapper);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = KafkaProducer.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(kafkaProducer, value);
    }

    @Test
    void push_success_sendsSerializedMessageToKafkaTemplate() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("key", "value");
        when(objectMapper.writeValueAsString(data)).thenReturn("{\"key\":\"value\"}");

        kafkaProducer.push("topic1", data);

        verify(objectMapper).writeValueAsString(data);
        verify(kafkaTemplate).send("topic1", "{\"key\":\"value\"}");
    }

    @Test
    void push_serializationFailure_throwsResponseStatusException() throws Exception {
        Map<String, Object> data = new HashMap<>();
        when(objectMapper.writeValueAsString(data))
                .thenThrow(new RuntimeException("serialization failed"));

        ResponseStatusException ex = assertThrows(ResponseStatusException.class,
                () -> kafkaProducer.push("topic1", data));

        assertEquals(400, ex.getStatus().value());
    }

    @Test
    void push_kafkaSendFailure_throwsResponseStatusException() throws Exception {
        Map<String, Object> data = new HashMap<>();
        when(objectMapper.writeValueAsString(data)).thenReturn("{}");
        when(kafkaTemplate.send(anyString(), anyString())).thenThrow(new RuntimeException("kafka down"));

        ResponseStatusException ex = assertThrows(ResponseStatusException.class,
                () -> kafkaProducer.push("topic1", data));

        assertEquals(400, ex.getStatus().value());
    }
}
