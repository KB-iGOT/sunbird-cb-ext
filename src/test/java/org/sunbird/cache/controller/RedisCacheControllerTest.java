package org.sunbird.cache.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.cache.service.RedisCacheService;
import org.sunbird.common.model.SBApiResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.when;

class RedisCacheControllerTest {

    @Mock
    private RedisCacheService redisCacheService;

    private RedisCacheController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new RedisCacheController(redisCacheService);
    }

    @Test
    void deleteCache_success_returnsResponseWithServiceCode() throws Exception {
        SBApiResponse apiResponse = new SBApiResponse();
        apiResponse.setResponseCode(HttpStatus.OK);
        when(redisCacheService.deleteCache()).thenReturn(apiResponse);

        ResponseEntity<?> response = controller.deleteCache();

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(apiResponse, response.getBody());
    }

    @Test
    void deleteCache_serviceThrows_propagatesException() throws Exception {
        when(redisCacheService.deleteCache()).thenThrow(new RuntimeException("redis down"));

        assertThrows(RuntimeException.class, () -> controller.deleteCache());
    }

    @Test
    void getKeys_success_returnsResponseWithServiceCode() throws Exception {
        SBApiResponse apiResponse = new SBApiResponse();
        apiResponse.setResponseCode(HttpStatus.OK);
        when(redisCacheService.getKeys()).thenReturn(apiResponse);

        ResponseEntity<?> response = controller.getKeys();

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(apiResponse, response.getBody());
    }

    @Test
    void getKeys_serviceThrows_propagatesException() throws Exception {
        when(redisCacheService.getKeys()).thenThrow(new RuntimeException("redis down"));

        assertThrows(RuntimeException.class, () -> controller.getKeys());
    }

    @Test
    void getKeysAndValues_success_returnsResponseWithServiceCode() throws Exception {
        SBApiResponse apiResponse = new SBApiResponse();
        apiResponse.setResponseCode(HttpStatus.OK);
        when(redisCacheService.getKeysAndValues()).thenReturn(apiResponse);

        ResponseEntity<?> response = controller.getKeysAndValues();

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(apiResponse, response.getBody());
    }
}
