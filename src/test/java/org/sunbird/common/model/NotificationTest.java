package org.sunbird.common.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

class NotificationTest {

    @Test
    void testNoArgConstructorAndSetters() {
        Notification notification = new Notification();
        EmailConfig config = new EmailConfig("subject1", "body1");
        Template template = new Template("templateId1", "templateName1", null);
        List<String> ids = Arrays.asList("id1", "id2");

        notification.setMode("email");
        notification.setDeliveryType("instant");
        notification.setConfig(config);
        notification.setIds(ids);
        notification.setTemplate(template);

        assertEquals("email", notification.getMode());
        assertEquals("instant", notification.getDeliveryType());
        assertEquals(config, notification.getConfig());
        assertEquals(ids, notification.getIds());
        assertEquals(template, notification.getTemplate());
    }

    @Test
    void testAllArgsConstructor() {
        EmailConfig config = new EmailConfig("subject2", "body2");
        Template template = new Template("templateId2", "templateName2", null);
        List<String> ids = Arrays.asList("id3", "id4");

        Notification notification = new Notification("sms", "scheduled", config, ids, template);

        assertEquals("sms", notification.getMode());
        assertEquals("scheduled", notification.getDeliveryType());
        assertEquals(config, notification.getConfig());
        assertEquals(ids, notification.getIds());
        assertEquals(template, notification.getTemplate());
    }

    @Test
    void testToString() {
        Notification notification = new Notification("sms", "scheduled", null, null, null);
        String result = notification.toString();
        assertTrue(result.contains("sms"));
        assertTrue(result.contains("scheduled"));
    }
}
