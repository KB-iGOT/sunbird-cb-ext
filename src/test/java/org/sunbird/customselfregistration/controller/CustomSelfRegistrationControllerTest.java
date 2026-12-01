package org.sunbird.customselfregistration.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.customselfregistration.service.CustomSelfRegistrationService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CustomSelfRegistrationControllerTest {

    @Mock
    private CustomSelfRegistrationService customSelfRegistrationService;

    private CustomSelfRegistrationController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new CustomSelfRegistrationController();
        java.lang.reflect.Field field = CustomSelfRegistrationController.class.getDeclaredField("customSelfRegistrationService");
        field.setAccessible(true);
        field.set(controller, customSelfRegistrationService);
    }

    private SBApiResponse responseWithCode(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    @Test
    void getBatchSessionQRPdf_delegatesToServiceAndReturnsOk() {
        Map<String, Object> requestBody = new HashMap<>();
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(customSelfRegistrationService.getSelfRegistrationQRAndLink(anyString(), anyMap())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.getBatchSessionQRPdf("token", requestBody);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
        verify(customSelfRegistrationService).getSelfRegistrationQRAndLink("token", requestBody);
    }

    @Test
    void getAllRegistrationQRCodesList_delegatesToServiceAndReturnsOk() {
        Map<String, Object> requestBody = new HashMap<>();
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(customSelfRegistrationService.getAllRegistrationQRCodesList(anyString(), anyMap())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.getAllRegistrationQRCodesList("token", requestBody);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
        verify(customSelfRegistrationService).getAllRegistrationQRCodesList("token", requestBody);
    }

    @Test
    void expireRegistrationQRCodes_delegatesToServiceAndReturnsOk() {
        Map<String, Object> requestBody = new HashMap<>();
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(customSelfRegistrationService.expireRegistrationQRCodes(anyMap())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.expireRegistrationQRCodes(requestBody);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
        verify(customSelfRegistrationService).expireRegistrationQRCodes(requestBody);
    }

    @Test
    void uploadImageToGCPContainer_success_returnsOkFromServiceResponseCode() {
        MockMultipartFile file = new MockMultipartFile("file", "logo.png", "image/png", new byte[]{1, 2, 3});
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(customSelfRegistrationService.uploadImageToGCPContainer(any(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.uploadImageToGCPContainer(file, "token");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
    }

    @Test
    void uploadImageToGCPContainer_failure_returnsServiceResponseCode() {
        MockMultipartFile file = new MockMultipartFile("file", "logo.png", "image/png", new byte[]{1, 2, 3});
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.INTERNAL_SERVER_ERROR);
        when(customSelfRegistrationService.uploadImageToGCPContainer(any(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.uploadImageToGCPContainer(file, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
    }

    @Test
    void isRegistrationQRActive_delegatesToServiceAndReturnsOk() {
        Map<String, Object> requestBody = new HashMap<>();
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.BAD_REQUEST);
        when(customSelfRegistrationService.isRegistrationQRActive(anyMap())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.isRegistrationQRActive(requestBody);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
        verify(customSelfRegistrationService).isRegistrationQRActive(requestBody);
    }

    @Test
    void expireRegistrationQRCodesByCronJob_delegatesToServiceAndReturnsOk() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(customSelfRegistrationService.expireRegistrationQRCodesByCronJob()).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.expireRegistrationQRCodesByCronJob();

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
        verify(customSelfRegistrationService).expireRegistrationQRCodesByCronJob();
    }
}
