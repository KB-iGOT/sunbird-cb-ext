package org.sunbird.progress.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SunbirdApiRequest;
import org.sunbird.progress.service.ContentProgressService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class ContentProgressControllerTest {

    @Mock private ContentProgressService service;

    private ContentProgressController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new ContentProgressController();
        java.lang.reflect.Field field = ContentProgressController.class.getDeclaredField("service");
        field.setAccessible(true);
        field.set(controller, service);
    }

    private SBApiResponse okResponse() {
        SBApiResponse response = new SBApiResponse("test.api");
        response.setResponseCode(HttpStatus.OK);
        return response;
    }

    @Test
    void updateContentProgress_returnsServiceResponseCode() {
        when(service.updateContentProgress(anyString(), any(SunbirdApiRequest.class))).thenReturn(okResponse());

        ResponseEntity<?> response = controller.updateContentProgress(new SunbirdApiRequest(), "token");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void getUserSessionDetailsAndCourseProgress_returnsServiceResponseCode() throws Exception {
        when(service.getUserSessionDetailsAndCourseProgress(anyString(), any(SunbirdApiRequest.class))).thenReturn(okResponse());

        ResponseEntity<?> response = controller.getUserSessionDetailsAndCourseProgress(new SunbirdApiRequest(), "token");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void updateContentAttendance_returnsServiceResponseCode() {
        when(service.updateContentAttendance(any(SunbirdApiRequest.class))).thenReturn(okResponse());

        ResponseEntity<?> response = controller.updateContentAttendance(new SunbirdApiRequest());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }
}
