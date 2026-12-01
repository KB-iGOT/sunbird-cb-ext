package org.sunbird.digilocker.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.digilocker.model.PullDocResponse;
import org.sunbird.digilocker.model.PullURIResponse;
import org.sunbird.digilocker.service.DigiLockerIntegrationService;

import java.lang.reflect.Field;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class DigiLockerIntegrationControllerTest {

    @Mock private DigiLockerIntegrationService digiLockerIntegrationService;

    private DigiLockerIntegrationController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new DigiLockerIntegrationController();
        Field field = DigiLockerIntegrationController.class.getDeclaredField("digiLockerIntegrationService");
        field.setAccessible(true);
        field.set(controller, digiLockerIntegrationService);
    }

    @Test
    void getURIRequestV1_delegatesToServiceAndReturnsOk() {
        PullURIResponse expected = new PullURIResponse();
        when(digiLockerIntegrationService.generateURIResponse(anyString(), anyString())).thenReturn(expected);

        ResponseEntity<PullURIResponse> response = controller.getURIRequestV1("hmac-value", "<PullURIRequest/>");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(expected, response.getBody());
    }

    @Test
    void getDocRequestV1_delegatesToServiceAndReturnsOk() {
        PullDocResponse expected = new PullDocResponse();
        when(digiLockerIntegrationService.generateDocResponse(anyString(), anyString())).thenReturn(expected);

        ResponseEntity<PullDocResponse> response = controller.getDocRequestV1("hmac-value", "<PullDocRequest/>");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(expected, response.getBody());
    }
}
