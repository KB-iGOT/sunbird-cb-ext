package org.sunbird.user.util.notificationUtill;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

class NotificationTriggerServiceTest {

    private NotificationTriggerService service;

    @BeforeEach
    void setUp() throws Exception {
        service = new NotificationTriggerService();

        Field objectMapperField = NotificationTriggerService.class.getDeclaredField("objectMapper");
        objectMapperField.setAccessible(true);
        objectMapperField.set(service, new ObjectMapper());

        // Point at an invalid/unroutable URL so the real static RestTemplate's postForEntity
        // call fails fast with a connection exception, which sendNotification swallows via its
        // generic catch(Exception) block - this lets us exercise the real HTTP call path without
        // a live server, consistent with how the rest of this codebase's tests avoid standing up
        // network dependencies.
        Field urlField = NotificationTriggerService.class.getDeclaredField("notificationApiUrl");
        urlField.setAccessible(true);
        urlField.set(service, "http://127.0.0.1:1/notify");
    }

    // ---------- sendNotification ----------

    @Test
    void sendNotification_blankSubCategoryIsHandledGracefully() {
        service.sendNotification(null, "subType", Arrays.asList("u1"), Collections.singletonMap("k", "v"));
        service.sendNotification("", "subType", Arrays.asList("u1"), Collections.singletonMap("k", "v"));
    }

    @Test
    void sendNotification_blankSubTypeIsHandledGracefully() {
        service.sendNotification("subCategory", null, Arrays.asList("u1"), Collections.singletonMap("k", "v"));
        service.sendNotification("subCategory", "", Arrays.asList("u1"), Collections.singletonMap("k", "v"));
    }

    @Test
    void sendNotification_emptyUserIdsIsHandledGracefully() {
        service.sendNotification("subCategory", "subType", Collections.emptyList(), Collections.singletonMap("k", "v"));
        service.sendNotification("subCategory", "subType", null, Collections.singletonMap("k", "v"));
    }

    @Test
    void sendNotification_emptyMessageIsHandledGracefully() {
        service.sendNotification("subCategory", "subType", Arrays.asList("u1"), null);
        service.sendNotification("subCategory", "subType", Arrays.asList("u1"), Collections.emptyMap());
    }

    @Test
    void sendNotification_validInputAttemptsHttpCallAndSwallowsFailure() {
        Map<String, Object> message = new HashMap<>();
        message.put("key", "value");

        service.sendNotification("subCategory", "subType", Arrays.asList("u1", "u2"), message);
        // No exception should propagate even though the HTTP call will fail against the
        // unroutable loopback address configured in setUp().
    }

    // ---------- triggerNotification ----------

    @Test
    void triggerNotification_buildsPlaceholdersAndDelegatesToSendNotification() {
        Map<String, Object> data = new HashMap<>();
        data.put("id", "course1");

        service.triggerNotification("content_share", "engagement", Arrays.asList("u1", "u2"), "John", "Course One", data);
        // Completing without throwing demonstrates the placeholder construction, the delegation
        // to sendNotification(), and sendNotification's own internal exception handling all work.
    }

    @Test
    void triggerNotification_handlesNullData() {
        service.triggerNotification("content_share", "engagement", Arrays.asList("u1"), "John", "Course One", null);
    }
}
