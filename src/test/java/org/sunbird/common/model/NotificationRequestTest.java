package org.sunbird.common.model;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class NotificationRequestTest {

    @Test
    void testSettersAndGetters() {
        NotificationRequest request = new NotificationRequest();

        Config config = new Config();
        Template template = new Template("data1", "id1", new HashMap<>());
        List<String> ids = new ArrayList<>();
        ids.add("id1");
        Map<String, String> rawData = new HashMap<>();
        rawData.put("key1", "value1");
        List<String> copyEmail = new ArrayList<>();
        copyEmail.add("test@example.com");

        request.setMode("email");
        request.setDeliveryType("message");
        request.setConfig(config);
        request.setIds(ids);
        request.setTemplate(template);
        request.setRawData(rawData);
        request.setCopyEmail(copyEmail);

        assertEquals("email", request.getMode());
        assertEquals("message", request.getDeliveryType());
        assertEquals(config, request.getConfig());
        assertEquals(ids, request.getIds());
        assertEquals(template, request.getTemplate());
        assertEquals(rawData, request.getRawData());
        assertEquals(copyEmail, request.getCopyEmail());
    }
}
