package org.sunbird.health.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.health.service.HealthService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class HealthControllerTest {

    @Mock
    private HealthService healthService;

    private HealthController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new HealthController(healthService);
    }

    @Test
    void healthCheck_success_returnsOk() throws Exception {
        SBApiResponse serviceResponse = new SBApiResponse();
        serviceResponse.setResponseCode(HttpStatus.OK);
        when(healthService.checkHealthStatus()).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.healthCheck();

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(serviceResponse, response.getBody());
        verify(healthService).checkHealthStatus();
    }

    @Test
    void healthCheck_serviceReturnsServiceUnavailable_propagatesStatus() throws Exception {
        SBApiResponse serviceResponse = new SBApiResponse();
        serviceResponse.setResponseCode(HttpStatus.SERVICE_UNAVAILABLE);
        when(healthService.checkHealthStatus()).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.healthCheck();

        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, response.getStatusCode());
    }

    @Test
    void healthCheck_serviceThrowsException_propagatesException() throws Exception {
        when(healthService.checkHealthStatus()).thenThrow(new RuntimeException("db down"));

        assertThrows(RuntimeException.class, () -> controller.healthCheck());
    }

    @Test
    void livenessCheck_success_returnsOkWithStatusMessage() throws Exception {
        ResponseEntity<?> response = controller.livenessCheck();

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals("Status ok", response.getBody());
    }
}
