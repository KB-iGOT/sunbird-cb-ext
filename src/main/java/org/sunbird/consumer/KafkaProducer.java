package org.sunbird.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

@Component
public class KafkaProducer {
    private Logger logger = LoggerFactory.getLogger(getClass().getName());
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public KafkaProducer(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public void push(String topic, Object data) {
        try {
            String message = objectMapper.writeValueAsString(data);
            logger.info("KafkaProducer::sendUserEmailData: topic: {}", topic);
            this.kafkaTemplate.send(topic, message);
            logger.info("Data sent to kafka topic {} and message is {}", topic, message);
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
        }

    }

    public void push(String topic, String key, Object data) {
        try {
            String message = objectMapper.writeValueAsString(data);
            logger.info("KafkaProducer::push: topic: {}, key: {}", topic, key);
            kafkaTemplate.send(topic, key, message);
            logger.info(
                    "Data sent to kafka topic {} with key {} and message {}",
                    topic, key, message);
        } catch (Exception e) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    e.getMessage());
        }
    }

}
