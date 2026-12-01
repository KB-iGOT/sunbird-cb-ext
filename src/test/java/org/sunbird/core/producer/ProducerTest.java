package org.sunbird.core.producer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.HashMap;
import java.util.Map;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

class ProducerTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private Producer producer;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        producer = new Producer();
        java.lang.reflect.Field field = Producer.class.getDeclaredField("kafkaTemplate");
        field.setAccessible(true);
        field.set(producer, kafkaTemplate);
    }

    /** A bean whose getter throws, forcing Jackson to raise a JsonProcessingException. */
    public static class Unserializable {
        public String getValue() {
            throw new RuntimeException("boom");
        }
    }

    @Test
    void push_success_sendsMessageToTopic() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("key1", "value1");

        producer.push("test-topic", payload);

        verify(kafkaTemplate).send(anyString(), anyString());
    }

    @Test
    void push_serializationFailure_doesNotSendMessage() {
        producer.push("test-topic", new Unserializable());

        verify(kafkaTemplate, never()).send(anyString(), anyString());
    }

    @Test
    void pushWithKey_success_sendsMessageWithKey() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("key1", "value1");

        producer.pushWithKey("test-topic", payload, "msg-key");

        verify(kafkaTemplate).send(anyString(), anyString(), anyString());
    }

    @Test
    void pushWithKey_serializationFailure_doesNotSendMessage() {
        producer.pushWithKey("test-topic", new Unserializable(), "msg-key");

        verify(kafkaTemplate, never()).send(anyString(), anyString(), anyString());
    }
}
