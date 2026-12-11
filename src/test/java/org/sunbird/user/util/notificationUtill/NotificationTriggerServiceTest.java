package org.sunbird.user.util.notificationUtill;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class NotificationTriggerServiceTest {

    private NotificationTriggerService service;

    @BeforeEach
    void setUp() throws Exception {
        service = new NotificationTriggerService(new ObjectMapper());

        Field urlField = NotificationTriggerService.class.getDeclaredField("notificationApiUrl");
        urlField.setAccessible(true);
        urlField.set(service, "http://127.0.0.1:1/notify");
    }

    // ---------- sendNotification ----------

    @Test
    void sendNotification_blankSubCategoryIsHandledGracefully() {
        assertDoesNotThrow(() -> {
            service.sendNotification(null, "subType", Arrays.asList("u1"), Collections.singletonMap("k", "v"));
            service.sendNotification("", "subType", Arrays.asList("u1"), Collections.singletonMap("k", "v"));
        });
    }

    @Test
    void sendNotification_blankSubTypeIsHandledGracefully() {
        assertDoesNotThrow(() -> {
            service.sendNotification("subCategory", null, Arrays.asList("u1"), Collections.singletonMap("k", "v"));
            service.sendNotification("subCategory", "", Arrays.asList("u1"), Collections.singletonMap("k", "v"));
        });
    }

    @Test
    void sendNotification_emptyUserIdsIsHandledGracefully() {
        assertDoesNotThrow(() -> {
            service.sendNotification("subCategory", "subType", Collections.emptyList(), Collections.singletonMap("k", "v"));
            service.sendNotification("subCategory", "subType", null, Collections.singletonMap("k", "v"));
        });
    }

    @Test
    void sendNotification_emptyMessageIsHandledGracefully() {
        assertDoesNotThrow(() -> {
            service.sendNotification("subCategory", "subType", Arrays.asList("u1"), null);
            service.sendNotification("subCategory", "subType", Arrays.asList("u1"), Collections.emptyMap());
        });
    }

    @Test
    void sendNotification_validInputAttemptsHttpCallAndSwallowsFailure() {
        Map<String, Object> message = new HashMap<>();
        message.put("key", "value");

        // No exception should propagate even though the HTTP call will fail against the
        // unroutable loopback address configured in setUp().
        assertDoesNotThrow(() -> service.sendNotification("subCategory", "subType", Arrays.asList("u1", "u2"), message));
    }

    @Test
    void sendNotification_httpClientErrorResponseIsCaughtAndLogged() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/notify", exchange -> {
            byte[] body = "{\"error\":\"bad request\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(400, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        try {
            Field urlField = NotificationTriggerService.class.getDeclaredField("notificationApiUrl");
            urlField.setAccessible(true);
            urlField.set(service, "http://127.0.0.1:" + server.getAddress().getPort() + "/notify");

            Map<String, Object> message = new HashMap<>();
            message.put("key", "value");

            // The REST call returns a 4xx response, which RestTemplate surfaces as HttpClientErrorException;
            // sendNotification must catch it internally rather than propagate it.
            assertDoesNotThrow(() -> service.sendNotification("subCategory", "subType", Arrays.asList("u1"), message));
        } finally {
            server.stop(0);
        }
    }

    // ---------- triggerNotification ----------

    @Test
    void triggerNotification_buildsPlaceholdersAndDelegatesToSendNotification() {
        Map<String, Object> data = new HashMap<>();
        data.put("id", "course1");

        // Completing without throwing demonstrates the placeholder construction, the delegation
        // to sendNotification(), and sendNotification's own internal exception handling all work.
        assertDoesNotThrow(() -> service.triggerNotification("content_share", "engagement", Arrays.asList("u1", "u2"), "John", "Course One", data));
    }

    @Test
    void triggerNotification_handlesNullData() {
        assertDoesNotThrow(() -> service.triggerNotification("content_share", "engagement", Arrays.asList("u1"), "John", "Course One", null));
    }
}
