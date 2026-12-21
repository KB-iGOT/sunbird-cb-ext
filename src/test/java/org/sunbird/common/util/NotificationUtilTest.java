package org.sunbird.common.util;

import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class NotificationUtilTest {

    private NotificationUtil notificationUtil() {
        return new NotificationUtil(mock(RestTemplate.class));
    }

    private void injectRestTemplate(NotificationUtil util, RestTemplate restTemplate) throws Exception {
        Field field = NotificationUtil.class.getDeclaredField("restTemplate");
        field.setAccessible(true);
        field.set(util, restTemplate);
    }

    // ---------- sendNotification(sendTo, params, senderMail, url, template, subject) ----------
    // This overload builds its own local RestTemplate, so we exercise it against an
    // unreachable URL - the request fails fast and is swallowed by the catch block.

    @Test
    void sendNotificationSingleOverloadSwallowsConnectionFailure() {
        NotificationUtil util = notificationUtil();
        List<String> sendTo = Collections.singletonList("user@example.com");
        Map<String, Object> params = new HashMap<>();
        params.put("key", "value");

        // No exception should escape - failure is logged internally.
        assertDoesNotThrow(() -> util.sendNotification(sendTo, params, "sender@example.com",
                "http://127.0.0.1:1/notify", "email-template", "subject"));
    }

    // ---------- sendNotification(List<Map<String,Object>>) - async, uses injected restTemplate ----------

    @Test
    void sendNotificationListOverloadPostsOnBackgroundThread() throws Exception {
        NotificationUtil util = notificationUtil();
        RestTemplate restTemplate = mock(RestTemplate.class);
        injectRestTemplate(util, restTemplate);
        when(restTemplate.postForEntity(anyString(), any(), org.mockito.ArgumentMatchers.eq(Object.class)))
                .thenReturn(ResponseEntity.ok().build());

        List<Map<String, Object>> notifications = new ArrayList<>();
        Map<String, Object> notification = new HashMap<>();
        notification.put("mode", "email");
        notifications.add(notification);

        util.sendNotification(notifications);

        verify(restTemplate, timeout(5000)).postForEntity(anyString(), any(), org.mockito.ArgumentMatchers.eq(Object.class));
    }

    @Test
    void sendNotificationListOverloadSwallowsExceptionFromRestTemplate() throws Exception {
        NotificationUtil util = notificationUtil();
        RestTemplate restTemplate = mock(RestTemplate.class);
        injectRestTemplate(util, restTemplate);
        when(restTemplate.postForEntity(anyString(), any(), org.mockito.ArgumentMatchers.eq(Object.class)))
                .thenThrow(new RuntimeException("boom"));

        List<Map<String, Object>> notifications = new ArrayList<>();
        notifications.add(new HashMap<>());

        util.sendNotification(notifications);

        verify(restTemplate, timeout(5000)).postForEntity(anyString(), any(), org.mockito.ArgumentMatchers.eq(Object.class));
        // The thrown exception is caught and logged internally - the test thread
        // must not see it propagate.
    }
}
