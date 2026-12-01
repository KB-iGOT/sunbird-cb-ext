package org.sunbird.nlw.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.core.producer.Producer;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ClaimEventKarmaPointsServiceImplTest {

    @Mock
    private Producer producer;

    @Mock
    private CbExtServerProperties serverProperties;

    private ClaimEventKarmaPointsServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new ClaimEventKarmaPointsServiceImpl();
        setField("producer", producer);
        setField("serverProperties", serverProperties);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = ClaimEventKarmaPointsServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    @Test
    void generateKarmaPointEventAndPushToKafka_pushesExpectedPayload() {
        when(serverProperties.getUserEventKarmaPointTopic()).thenReturn("karma-point-topic");

        service.generateKarmaPointEventAndPushToKafka("user1", "event1", "batch1", 123456789L);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(producer).pushWithKey(org.mockito.ArgumentMatchers.eq("karma-point-topic"), captor.capture(), org.mockito.ArgumentMatchers.eq("user1"));

        Map<String, Object> payload = captor.getValue();
        assertEquals("user1", payload.get("user_id"));
        assertEquals(123456789L, payload.get("ets"));
        assertEquals("event1", payload.get("event_id"));
        assertEquals("batch1", payload.get("batch_id"));
    }
}
