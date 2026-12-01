package org.sunbird.operationalreports.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.core.io.InputStreamResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.ProjectUtil;
import org.sunbird.operationalreports.service.OperationalReportService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OperationalReportControllerTest {

    @Mock
    private OperationalReportService operationalReport;

    private OperationalReportController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new OperationalReportController();
        java.lang.reflect.Field field = OperationalReportController.class.getDeclaredField("operationalReport");
        field.setAccessible(true);
        field.set(controller, operationalReport);
    }

    @Test
    void grantAccess_delegatesAndReturnsResponseCode() {
        SBApiResponse response = ProjectUtil.createDefaultResponse("api.grant.access.report");
        response.setResponseCode(HttpStatus.OK);
        when(operationalReport.grantReportAccessToMDOAdmin(anyMap(), anyString())).thenReturn(response);

        Map<String, Object> request = new HashMap<>();
        ResponseEntity<SBApiResponse> result = controller.grantAccess(request, "token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
        verify(operationalReport).grantReportAccessToMDOAdmin(request, "token");
    }

    @Test
    void downloadFile_delegatesToService() throws Exception {
        ResponseEntity<InputStreamResource> expected = ResponseEntity.ok().body(mock(InputStreamResource.class));
        when(operationalReport.downloadFile(anyString())).thenReturn(expected);

        ResponseEntity<InputStreamResource> result = controller.downloadFile("token");

        assertSame(expected, result);
        verify(operationalReport).downloadFile("token");
    }

    @Test
    void getFileInfo_delegatesToService() {
        SBApiResponse response = ProjectUtil.createDefaultResponse("api.getfileinfo.report");
        when(operationalReport.getFileInfo(anyString())).thenReturn(response);

        SBApiResponse result = controller.getFileInfo("token");

        assertSame(response, result);
        verify(operationalReport).getFileInfo("token");
    }

    @Test
    void readAccess_adminApi_delegatesWithTrueFlag() throws Exception {
        SBApiResponse response = ProjectUtil.createDefaultResponse("api.read.access.report");
        response.setResponseCode(HttpStatus.OK);
        when(operationalReport.readGrantAccess(anyString(), anyBoolean())).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.readAccess("token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        verify(operationalReport).readGrantAccess("token", true);
    }

    @Test
    void mdoLeaderReadAccess_delegatesWithFalseFlag() throws Exception {
        SBApiResponse response = ProjectUtil.createDefaultResponse("api.read.access.report");
        response.setResponseCode(HttpStatus.OK);
        when(operationalReport.readGrantAccess(anyString(), anyBoolean())).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.mdoLeaderReadAccess("token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        verify(operationalReport).readGrantAccess("token", false);
    }

    @Test
    void downloadIndividualReport_delegatesToService() throws Exception {
        ResponseEntity<InputStreamResource> expected = ResponseEntity.ok().body(mock(InputStreamResource.class));
        when(operationalReport.downloadIndividualReport(anyString(), anyString(), anyMap())).thenReturn(expected);
        Map<String, Object> requestBody = new HashMap<>();

        ResponseEntity<?> result = controller.downloadIndividualReport("org1", "token", requestBody);

        assertSame(expected, result);
        verify(operationalReport).downloadIndividualReport("org1", "token", requestBody);
    }

    @Test
    void downloadOperationalReportV3_delegatesToService() {
        Map<String, Object> responseBody = new HashMap<>();
        responseBody.put("status", "SUCCESS");
        ResponseEntity<Map<String, Object>> expected = ResponseEntity.ok(responseBody);
        when(operationalReport.operationalReportDownloadV3(anyString(), anyString(), anyMap(), any()))
                .thenReturn(expected);
        Map<String, Object> requestBody = new HashMap<>();
        javax.servlet.http.HttpServletRequest servletRequest = mock(javax.servlet.http.HttpServletRequest.class);

        ResponseEntity<Map<String, Object>> result =
                controller.downloadOperationalReportV3("org1", "token", requestBody, servletRequest);

        assertNotNull(result);
        assertSame(expected, result);
        verify(operationalReport).operationalReportDownloadV3("org1", "token", requestBody, servletRequest);
    }
}
