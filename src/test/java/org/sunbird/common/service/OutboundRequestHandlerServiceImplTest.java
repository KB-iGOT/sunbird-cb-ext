package org.sunbird.common.service;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;
import org.sunbird.common.util.Constants;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OutboundRequestHandlerServiceImplTest {

    private OutboundRequestHandlerServiceImpl service;
    private RestTemplate restTemplate;

    @BeforeEach
    void setUp() {
        // Enable debug logging for the service's logger so the isDebugEnabled() branches
        // (captured once at CbExtLogger construction time, below) are exercised too.
        Configurator.setLevel(OutboundRequestHandlerServiceImpl.class.getName(), Level.DEBUG);
        restTemplate = mock(RestTemplate.class);
        service = new OutboundRequestHandlerServiceImpl(restTemplate);
    }

    private HttpClientErrorException clientErrorWithBody(String json) {
        return new HttpClientErrorException(HttpStatus.BAD_REQUEST, "Bad Request",
                json.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
    }

    private Map<String, Object> sampleResponseMap() {
        Map<String, Object> map = new HashMap<>();
        map.put("key", "value");
        return map;
    }

    // ---------- fetchResultUsingPost(uri, request) ----------

    @Test
    void fetchResultUsingPostTwoArgReturnsResponseOnSuccess() {
        Map<String, Object> expected = sampleResponseMap();
        when(restTemplate.postForObject(anyString(), any(), eq(Map.class))).thenReturn(expected);
        Object result = service.fetchResultUsingPost("http://host/api", new HashMap<>());
        assertEquals(expected, result);
    }

    @Test
    void fetchResultUsingPostTwoArgParsesErrorBodyOnClientError() {
        when(restTemplate.postForObject(anyString(), any(), eq(Map.class)))
                .thenThrow(clientErrorWithBody("{\"error\":\"bad\"}"));
        Object result = service.fetchResultUsingPost("http://host/api", new HashMap<>());
        assertTrue(result instanceof Map);
        assertEquals("bad", ((Map) result).get("error"));
    }

    @Test
    void fetchResultUsingPostTwoArgReturnsNullWhenErrorBodyUnparsable() {
        when(restTemplate.postForObject(anyString(), any(), eq(Map.class)))
                .thenThrow(clientErrorWithBody("not-json"));
        Object result = service.fetchResultUsingPost("http://host/api", new HashMap<>());
        assertNull(result);
    }

    @Test
    void fetchResultUsingPostTwoArgReturnsNullOnGenericException() {
        when(restTemplate.postForObject(anyString(), any(), eq(Map.class)))
                .thenThrow(new RuntimeException("boom"));
        Object result = service.fetchResultUsingPost("http://host/api", new HashMap<>());
        assertNull(result);
    }

    // ---------- fetchResult(uri) ----------

    @Test
    void fetchResultReturnsResponseOnSuccess() {
        Map<String, Object> expected = sampleResponseMap();
        when(restTemplate.getForObject(anyString(), eq(Map.class))).thenReturn(expected);
        assertEquals(expected, service.fetchResult("http://host/api"));
    }

    @Test
    void fetchResultParsesErrorBodyOnClientError() {
        when(restTemplate.getForObject(anyString(), eq(Map.class)))
                .thenThrow(clientErrorWithBody("{\"error\":\"nf\"}"));
        Object result = service.fetchResult("http://host/api");
        assertTrue(result instanceof Map);
        assertEquals("nf", ((Map) result).get("error"));
    }

    @Test
    void fetchResultReturnsOriginalErrorResponseWhenBodyUnparsable() {
        when(restTemplate.getForObject(anyString(), eq(Map.class)))
                .thenThrow(clientErrorWithBody("not-json"));
        // The inner readValue parse fails and is swallowed, falling back to the
        // (still-null) response captured before the HttpClientErrorException.
        Object result = service.fetchResult("http://host/api");
        assertNull(result);
    }

    @Test
    void fetchResultReturnsNullOnGenericException() {
        when(restTemplate.getForObject(anyString(), eq(Map.class)))
                .thenThrow(new RuntimeException("boom"));
        assertNull(service.fetchResult("http://host/api"));
    }

    // ---------- fetchUsingGetWithHeaders ----------

    @Test
    void fetchUsingGetWithHeadersReturnsBodyWhenHeadersProvided() {
        Map<String, Object> expected = sampleResponseMap();
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Map.class)))
                .thenReturn(ResponseEntity.ok(expected));
        Map<String, String> headers = new HashMap<>();
        headers.put("Authorization", "token");
        Object result = service.fetchUsingGetWithHeaders("http://host/api", headers);
        assertEquals(expected, result);
    }

    @Test
    void fetchUsingGetWithHeadersReturnsBodyWhenHeadersEmpty() {
        Map<String, Object> expected = sampleResponseMap();
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Map.class)))
                .thenReturn(ResponseEntity.ok(expected));
        Object result = service.fetchUsingGetWithHeaders("http://host/api", Collections.emptyMap());
        assertEquals(expected, result);
    }

    @Test
    void fetchUsingGetWithHeadersReturnsNullOnClientError() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Map.class)))
                .thenThrow(clientErrorWithBody("{\"error\":\"x\"}"));
        assertNull(service.fetchUsingGetWithHeaders("http://host/api", null));
    }

    @Test
    void fetchUsingGetWithHeadersReturnsNullOnGenericException() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Map.class)))
                .thenThrow(new RuntimeException("boom"));
        assertNull(service.fetchUsingGetWithHeaders("http://host/api", null));
    }

    // ---------- fetchUsingGetWithHeadersProfile ----------

    @Test
    void fetchUsingGetWithHeadersProfileReturnsBodyOnSuccess() {
        Map<String, Object> expected = sampleResponseMap();
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Map.class)))
                .thenReturn(ResponseEntity.ok(expected));
        Map<String, String> headers = new HashMap<>();
        headers.put("h1", "v1");
        Object result = service.fetchUsingGetWithHeadersProfile("http://host/api", headers);
        assertEquals(expected, result);
    }

    @Test
    void fetchUsingGetWithHeadersProfileParsesErrorBodyOnClientError() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Map.class)))
                .thenThrow(clientErrorWithBody("{\"error\":\"profile\"}"));
        Object result = service.fetchUsingGetWithHeadersProfile("http://host/api", null);
        assertTrue(result instanceof Map);
        assertEquals("profile", ((Map) result).get("error"));
    }

    @Test
    void fetchUsingGetWithHeadersProfileReturnsNullWhenErrorBodyUnparsable() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Map.class)))
                .thenThrow(clientErrorWithBody("not-json"));
        assertNull(service.fetchUsingGetWithHeadersProfile("http://host/api", null));
    }

    @Test
    void fetchUsingGetWithHeadersProfileReturnsNullOnGenericException() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Map.class)))
                .thenThrow(new RuntimeException("boom"));
        assertNull(service.fetchUsingGetWithHeadersProfile("http://host/api", null));
    }

    // ---------- fetchResultUsingPost(uri, request, headersValues) ----------

    @Test
    void fetchResultUsingPostThreeArgReturnsResponseOnSuccessWithHeaders() {
        Map<String, Object> expected = sampleResponseMap();
        when(restTemplate.postForObject(anyString(), any(), eq(Map.class))).thenReturn(expected);
        Map<String, String> headers = new HashMap<>();
        headers.put("h1", "v1");
        Map<String, Object> result = service.fetchResultUsingPost("http://host/api", new HashMap<>(), headers);
        assertEquals(expected, result);
    }

    @Test
    void fetchResultUsingPostThreeArgParsesErrorBodyOnHttpStatusCodeException() {
        when(restTemplate.postForObject(anyString(), any(), eq(Map.class)))
                .thenThrow(clientErrorWithBody("{\"error\":\"status\"}"));
        Map<String, Object> result = service.fetchResultUsingPost("http://host/api", new HashMap<>(), null);
        assertEquals("status", result.get("error"));
    }

    @Test
    void fetchResultUsingPostThreeArgReturnsNullWhenErrorBodyUnparsable() {
        when(restTemplate.postForObject(anyString(), any(), eq(Map.class)))
                .thenThrow(clientErrorWithBody("not-json"));
        Map<String, Object> result = service.fetchResultUsingPost("http://host/api", new HashMap<>(), null);
        assertNull(result);
    }

    /** A request bean whose getter throws, forcing Jackson to raise a JsonProcessingException. */
    public static class Unserializable {
        public String getValue() {
            throw new RuntimeException("boom");
        }
    }

    @Test
    void fetchResultUsingPostThreeArgCatchesJsonProcessingExceptionFromRequestSerialization() {
        // log.isDebugEnabled() is true (set in @BeforeEach), so the debug block
        // serializing the request runs before postForObject is even called, and an
        // unserializable request triggers the JsonProcessingException-handling branch.
        Map<String, Object> result = service.fetchResultUsingPost("http://host/api", new Unserializable(), null);
        assertNull(result);
    }

    // ---------- fetchResultUsingPatch ----------

    @Test
    void fetchResultUsingPatchReturnsResponseOnSuccess() {
        Map<String, Object> expected = sampleResponseMap();
        when(restTemplate.patchForObject(anyString(), any(), eq(Map.class))).thenReturn(expected);
        Map<String, Object> result = service.fetchResultUsingPatch("http://host/api", new HashMap<>(), null);
        assertEquals(expected, result);
    }

    @Test
    void fetchResultUsingPatchParsesErrorBodyAndAddsStatusOnValidJson() {
        when(restTemplate.patchForObject(anyString(), any(), eq(Map.class)))
                .thenThrow(clientErrorWithBody("{\"error\":\"patch-fail\"}"));
        Map<String, String> headers = new HashMap<>();
        headers.put("h1", "v1");
        Map<String, Object> result = service.fetchResultUsingPatch("http://host/api", new HashMap<>(), headers);
        assertEquals("patch-fail", result.get("error"));
        assertEquals(400, result.get(Constants.STATUS));
    }

    @Test
    void fetchResultUsingPatchBuildsErrorMapWhenBodyUnparsable() {
        when(restTemplate.patchForObject(anyString(), any(), eq(Map.class)))
                .thenThrow(clientErrorWithBody("not-json"));
        Map<String, Object> result = service.fetchResultUsingPatch("http://host/api", new HashMap<>(), null);
        assertEquals(400, result.get(Constants.STATUS));
        assertTrue(result.containsKey(Constants.ERROR_MESSAGE));
    }

    @Test
    void fetchResultUsingPatchReturnsEmptyMapWhenResponseNull() {
        when(restTemplate.patchForObject(anyString(), any(), eq(Map.class))).thenReturn(null);
        Map<String, Object> result = service.fetchResultUsingPatch("http://host/api", new HashMap<>(), null);
        assertTrue(result.isEmpty());
    }

    // ---------- fetchResultUsingPostAsString ----------

    @Test
    void fetchResultUsingPostAsStringReturnsResponseOnSuccess() {
        when(restTemplate.postForObject(anyString(), any(), eq(String.class))).thenReturn("plain-response");
        Object result = service.fetchResultUsingPostAsString("http://host/api", new HashMap<>());
        assertEquals("plain-response", result);
    }

    @Test
    void fetchResultUsingPostAsStringParsesErrorBodyOnClientError() {
        when(restTemplate.postForObject(anyString(), any(), eq(String.class)))
                .thenThrow(clientErrorWithBody("{\"error\":\"str\"}"));
        Object result = service.fetchResultUsingPostAsString("http://host/api", new HashMap<>());
        assertTrue(result instanceof Map);
        assertEquals("str", ((Map) result).get("error"));
    }

    @Test
    void fetchResultUsingPostAsStringReturnsNullOnGenericException() {
        when(restTemplate.postForObject(anyString(), any(), eq(String.class)))
                .thenThrow(new RuntimeException("boom"));
        assertNull(service.fetchResultUsingPostAsString("http://host/api", new HashMap<>()));
    }

    // ---------- fetchResultUsingDelete ----------

    @Test
    void fetchResultUsingDeleteReturnsResponseOnSuccess() {
        Map<String, Object> expected = sampleResponseMap();
        when(restTemplate.exchange(anyString(), eq(HttpMethod.DELETE), any(HttpEntity.class), eq(Map.class)))
                .thenReturn(ResponseEntity.ok(expected));
        Map<String, String> headers = new HashMap<>();
        headers.put("h1", "v1");
        Map<String, Object> result = service.fetchResultUsingDelete("http://host/api", null, headers);
        assertEquals(expected, result);
    }

    @Test
    void fetchResultUsingDeleteParsesErrorBodyOnClientError() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.DELETE), any(HttpEntity.class), eq(Map.class)))
                .thenThrow(clientErrorWithBody("{\"error\":\"del\"}"));
        Map<String, Object> result = service.fetchResultUsingDelete("http://host/api", null, null);
        assertEquals("del", result.get("error"));
    }

    @Test
    void fetchResultUsingDeleteReturnsEmptyMapWhenErrorBodyUnparsable() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.DELETE), any(HttpEntity.class), eq(Map.class)))
                .thenThrow(clientErrorWithBody("not-json"));
        Map<String, Object> result = service.fetchResultUsingDelete("http://host/api", null, null);
        assertTrue(result.isEmpty());
    }

    @Test
    void fetchResultUsingDeleteReturnsEmptyMapOnGenericException() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.DELETE), any(HttpEntity.class), eq(Map.class)))
                .thenThrow(new RuntimeException("boom"));
        Map<String, Object> result = service.fetchResultUsingDelete("http://host/api", null, null);
        assertTrue(result.isEmpty());
    }

    @Test
    void fetchResultUsingDeleteReturnsEmptyMapWhenResponseBodyNull() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.DELETE), any(HttpEntity.class), eq(Map.class)))
                .thenReturn(ResponseEntity.ok(null));
        Map<String, Object> result = service.fetchResultUsingDelete("http://host/api", null, null);
        assertTrue(result.isEmpty());
    }

    // ---------- fetchResultUsingGet ----------

    @Test
    void fetchResultUsingGetReturnsResponseOnSuccessWithHeaders() {
        Map<String, Object> expected = sampleResponseMap();
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Map.class)))
                .thenReturn(ResponseEntity.ok(expected));
        Map<String, String> headers = new HashMap<>();
        headers.put("h1", "v1");
        Map<String, Object> result = service.fetchResultUsingGet("http://host/api", headers);
        assertEquals(expected, result);
    }

    @Test
    void fetchResultUsingGetParsesErrorBodyOnClientError() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Map.class)))
                .thenThrow(clientErrorWithBody("{\"error\":\"get\"}"));
        Map<String, Object> result = service.fetchResultUsingGet("http://host/api", null);
        assertEquals("get", result.get("error"));
    }

    @Test
    void fetchResultUsingGetReturnsNullWhenErrorBodyUnparsable() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Map.class)))
                .thenThrow(clientErrorWithBody("not-json"));
        Map<String, Object> result = service.fetchResultUsingGet("http://host/api", null);
        assertNull(result);
    }
}
