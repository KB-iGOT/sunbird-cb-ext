package org.sunbird.nlw.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.nlw.service.PublicUserEventBulkonboardService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class PublicUserEventBulkonboardControllerTest {

    @Mock
    private PublicUserEventBulkonboardService nlwService;

    private PublicUserEventBulkonboardController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new PublicUserEventBulkonboardController();
        java.lang.reflect.Field field = PublicUserEventBulkonboardController.class.getDeclaredField("nlwService");
        field.setAccessible(true);
        field.set(controller, nlwService);
    }

    @Test
    void processEventUsersForCertificate_delegatesAndReturnsServiceResponseCode() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        when(nlwService.bulkOnboard(any(), anyString(), anyString(), anyString(), anyString())).thenReturn(response);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        ResponseEntity<?> result = controller.processEventUsersForCertificate(file, "event1", "batch1", "false", "false");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void getUserEventBulkOnboardDetails_delegatesAndReturnsServiceResponseCode() {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        when(nlwService.getUserEventBulkOnboardDetails(anyString())).thenReturn(response);

        ResponseEntity<?> result = controller.getUserEventBulkOnboardDetails("event1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void downloadFile_delegatesToService() {
        ResponseEntity<Object> serviceResult = ResponseEntity.status(HttpStatus.OK).build();
        when(nlwService.downloadFile(anyString())).thenReturn((ResponseEntity) serviceResult);

        ResponseEntity<?> result = controller.downloadFile("report.csv");

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void processEventUsersForCertificateV2_delegatesAndReturnsServiceResponseCode() {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.BAD_REQUEST);
        when(nlwService.bulkMarkAttendance(any(), anyString(), anyString(), anyString(), anyString(), anyString())).thenReturn(response);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        ResponseEntity<?> result = controller.processEventUsersForCertificateV2(file, "event1", "batch1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, result.getStatusCode());
        assertEquals(response, result.getBody());
    }
}
