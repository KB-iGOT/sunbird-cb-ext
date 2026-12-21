package org.sunbird.peervalidation.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.peervalidation.service.PeerValidationService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PeerValidationControllerTest {

    @Mock
    private PeerValidationService peerValidationService;

    private PeerValidationController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new PeerValidationController(peerValidationService);
    }

    @Test
    void reportInit_success_returnsOk() {
        SBApiResponse serviceResponse = new SBApiResponse();
        serviceResponse.setResponseCode(HttpStatus.OK);
        when(peerValidationService.initReportDownload("form1", "token1")).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.reportInit("form1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(serviceResponse, response.getBody());
        verify(peerValidationService).initReportDownload("form1", "token1");
    }

    @Test
    void reportInit_serviceReturnsBadRequest_propagatesStatus() {
        SBApiResponse serviceResponse = new SBApiResponse();
        serviceResponse.setResponseCode(HttpStatus.BAD_REQUEST);
        when(peerValidationService.initReportDownload("form1", "token1")).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.reportInit("form1", "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void reportList_success_returnsOk() {
        SBApiResponse serviceResponse = new SBApiResponse();
        serviceResponse.setResponseCode(HttpStatus.OK);
        when(peerValidationService.listReportDownloads("token1")).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.reportList("token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(serviceResponse, response.getBody());
        verify(peerValidationService).listReportDownloads("token1");
    }

    @Test
    void reportList_serviceReturnsInternalServerError_propagatesStatus() {
        SBApiResponse serviceResponse = new SBApiResponse();
        serviceResponse.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        when(peerValidationService.listReportDownloads("token1")).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.reportList("token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }
}
