package org.sunbird.bpreports.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.bpreports.service.BPReportsService;
import org.sunbird.bpreports.service.BPReportsServiceV2;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class BPReportsControllerTest {

    @Mock private BPReportsService bpReportsService;
    @Mock private BPReportsServiceV2 bpReportsServiceV2;

    private BPReportsController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new BPReportsController(bpReportsService, bpReportsServiceV2);
    }

    private SBApiResponse response(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    private Map<String, Object> requestBody() {
        Map<String, Object> body = new HashMap<>();
        body.put(Constants.REQUEST, new HashMap<>());
        return body;
    }

    @Test
    void generateBPReport_delegatesToV1ServiceAndReturnsResponse() {
        when(bpReportsService.generateBPReport(anyMap(), anyString())).thenReturn(response(HttpStatus.OK));

        ResponseEntity<SBApiResponse> result = controller.generateBPReport("token", requestBody());

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void getBulkUploadDetails_delegatesToV1ServiceAndReturnsResponse() {
        when(bpReportsService.getBPReportStatus(anyMap(), anyString())).thenReturn(response(HttpStatus.OK));

        ResponseEntity<?> result = controller.getBulkUploadDetails("token", requestBody());

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void downloadFile_delegatesToV1Service() {
        ResponseEntity<org.springframework.core.io.Resource> expected =
                ResponseEntity.status(HttpStatus.OK).body(mock(org.springframework.core.io.Resource.class));
        when(bpReportsService.downloadBPReport("token", "org1", "course1", "batch1", "file.xlsx")).thenReturn(expected);

        ResponseEntity<?> result = controller.downloadFile("token", "org1", "course1", "batch1", "file.xlsx");

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void generateBPReportV2_delegatesToV2ServiceAndReturnsResponse() {
        when(bpReportsServiceV2.generateBPReportV2(anyMap(), anyString())).thenReturn(response(HttpStatus.OK));

        ResponseEntity<SBApiResponse> result = controller.generateBPReportV2("token", requestBody());

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void getBPReportStatusV2_delegatesToV2ServiceAndReturnsResponse() {
        when(bpReportsServiceV2.getBPReportStatusV2(anyMap(), anyString())).thenReturn(response(HttpStatus.BAD_REQUEST));

        ResponseEntity<SBApiResponse> result = controller.getBPReportStatusV2("token", requestBody());

        assertEquals(HttpStatus.BAD_REQUEST, result.getStatusCode());
    }

    @Test
    void getBPReportList_delegatesToV2ServiceAndReturnsResponse() {
        when(bpReportsServiceV2.getBPReportList(anyMap(), anyString())).thenReturn(response(HttpStatus.OK));

        ResponseEntity<SBApiResponse> result = controller.getBPReportList("token", requestBody());

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }
}
