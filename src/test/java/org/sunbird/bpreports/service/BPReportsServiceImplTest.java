package org.sunbird.bpreports.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.core.io.Resource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.cassandra.utils.CassandraOperationImpl;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.storage.service.StorageService;
import org.sunbird.user.service.UserUtilityService;

import java.io.File;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class BPReportsServiceImplTest {

    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private UserUtilityService userUtilityService;
    @Mock private CassandraOperationImpl cassandraOperation;
    @Mock private Producer kafkaProducer;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private StorageService storageService;

    private BPReportsServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new BPReportsServiceImpl(
                accessTokenValidator, userUtilityService, cassandraOperation,
                kafkaProducer, serverProperties, storageService);

        when(serverProperties.getKafkaTopicBPReport()).thenReturn("bp-report-topic");
        when(serverProperties.getBpEnrolmentReportContainerName()).thenReturn("bp-container");
    }


    private void mockSameOrgUser(String userId, String orgId) {
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, orgId);
            userInfoMap.put(userId, info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());
    }

    private Map<String, Object> validGenerateRequest() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);
        return requestBody;
    }

    // ---------- generateBPReport ----------

    @Test
    void generateBPReport_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.generateBPReport(validGenerateRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void generateBPReport_missingCourseIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.generateBPReport(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.COURSE_ID_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReport_invalidReportRequesterReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, "SOME_RANDOM_ROLE");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.generateBPReport(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.REPORT_REQUESTER_ERR_MSG, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReport_userOrgMismatchReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "someOtherOrg");

        SBApiResponse response = service.generateBPReport(validGenerateRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Requested User is not belongs to same organisation.", response.getParams().getErrmsg());
    }

    @Test
    void generateBPReport_existingReportInProgressReturnsOkInProgress() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.STATUS_IN_PROGRESS_UPPERCASE);
        existing.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(existing);

        SBApiResponse response = service.generateBPReport(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.STATUS_IN_PROGRESS_UPPERCASE, response.getResult().get(Constants.STATUS));
    }

    @Test
    void generateBPReport_existingReportNotInProgress_updateSuccess() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.FAILED_UPPERCASE);
        existing.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(existing);

        Map<String, Object> updateResponse = new HashMap<>();
        updateResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResponse);

        SBApiResponse response = service.generateBPReport(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        verify(kafkaProducer).push(anyString(), any());
    }

    @Test
    void generateBPReport_existingReportNotInProgress_updateFails() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.FAILED_UPPERCASE);
        existing.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(existing);

        Map<String, Object> updateResponse = new HashMap<>();
        updateResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResponse);

        SBApiResponse response = service.generateBPReport(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void generateBPReport_existingReportNotInProgress_updateThrowsException() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.FAILED_UPPERCASE);
        existing.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(existing);

        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.generateBPReport(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void generateBPReport_noExistingReport_insertSuccess() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        SBApiResponse response = service.generateBPReport(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        verify(kafkaProducer).push(anyString(), any());
    }

    @Test
    void generateBPReport_noExistingReport_insertFails() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        Map<String, Object> updateResponse = new HashMap<>();
        updateResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResponse);

        SBApiResponse response = service.generateBPReport(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void generateBPReport_noExistingReport_insertThrowsException() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.generateBPReport(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void generateBPReport_emptyRequestReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();

        SBApiResponse response = service.generateBPReport(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_REQUEST, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReport_missingBatchIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.generateBPReport(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.BATCH_ID_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReport_missingOrgIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.generateBPReport(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ORG_ID_KEY_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReport_missingReportRequesterReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.generateBPReport(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.REPORT_REQUESTER_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReport_noExistingReport_insertSuccessWithSurveyId() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        Map<String, Object> requestBody = validGenerateRequest();
        ((Map<String, Object>) requestBody.get(Constants.REQUEST)).put(Constants.SURVEY_ID, "survey1");

        SBApiResponse response = service.generateBPReport(requestBody, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer).push(anyString(), any());
    }

    @Test
    void generateBPReport_existingReportNotInProgress_updateSuccessWithSurveyId() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.FAILED_UPPERCASE);
        existing.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(existing);

        Map<String, Object> updateResponse = new HashMap<>();
        updateResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResponse);

        Map<String, Object> requestBody = validGenerateRequest();
        ((Map<String, Object>) requestBody.get(Constants.REQUEST)).put(Constants.SURVEY_ID, "survey1");

        SBApiResponse response = service.generateBPReport(requestBody, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer).push(anyString(), any());
    }

    @Test
    void generateBPReport_unexpectedExceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.generateBPReport(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- getBPReportStatus ----------

    @Test
    void getBPReportStatus_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.getBPReportStatus(validGenerateRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getBPReportStatus_missingBatchIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.getBPReportStatus(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.BATCH_ID_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void getBPReportStatus_userOrgMismatchReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "someOtherOrg");

        SBApiResponse response = service.getBPReportStatus(validGenerateRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getBPReportStatus_emptyReportListReturnsOkWithMessage() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getBPReportStatus(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("Report is not available. Please generate the report", response.getParams().getErrmsg());
    }

    @Test
    void getBPReportStatus_nonEmptyReportListReturnsSuccessful() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");
        List<Map<String, Object>> reportList = new ArrayList<>();
        reportList.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(reportList);

        SBApiResponse response = service.getBPReportStatus(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBPReportStatus_missingCourseIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.getBPReportStatus(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.COURSE_ID_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void getBPReportStatus_missingOrgIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.getBPReportStatus(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ORG_ID_KEY_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void getBPReportStatus_missingReportRequesterReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.getBPReportStatus(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.REPORT_REQUESTER_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void getBPReportStatus_invalidReportRequesterReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, "SOME_RANDOM_ROLE");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.getBPReportStatus(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.REPORT_REQUESTER_ERR_MSG, response.getParams().getErrmsg());
    }

    @Test
    void getBPReportStatus_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.getBPReportStatus(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- downloadBPReport ----------

    @Test
    void downloadBPReport_blankUserIdReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        ResponseEntity<Resource> response = service.downloadBPReport("token", "org1", "course1", "batch1", "report.xlsx");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadBPReport_missingLocalFileReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        ResponseEntity<Resource> response = service.downloadBPReport("token", "org1", "course1", "batch1",
                "nonexistent-report-" + System.nanoTime() + ".xlsx");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void downloadBPReport_successReturnsFileContent() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        String fileName = "report-" + System.nanoTime() + ".xlsx";
        File file = new File(Constants.LOCAL_BASE_PATH + fileName);
        file.getParentFile().mkdirs();
        try (OutputStream out = new FileOutputStream(file)) {
            out.write("dummy content".getBytes());
        }

        try {
            ResponseEntity<Resource> response = service.downloadBPReport("token", "org1", "course1", "batch1", fileName);

            assertEquals(HttpStatus.OK, response.getStatusCode());
            assertNotNull(response.getBody());
        } finally {
            assertFalse(file.exists());
        }
    }

    @Test
    void downloadBPReport_csvFileReturnsFileContent() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        String fileName = "report-" + System.nanoTime() + ".csv";
        File file = new File(Constants.LOCAL_BASE_PATH + fileName);
        file.getParentFile().mkdirs();
        try (OutputStream out = new FileOutputStream(file)) {
            out.write("dummy content".getBytes());
        }

        try {
            ResponseEntity<Resource> response = service.downloadBPReport("token", "org1", "course1", "batch1", fileName);

            assertEquals(HttpStatus.OK, response.getStatusCode());
            assertNotNull(response.getBody());
        } finally {
            assertFalse(file.exists());
        }
    }

    @Test
    void downloadBPReport_unexpectedExceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        ResponseEntity<Resource> response = service.downloadBPReport("token", "org1", "course1", "batch1", "report.xlsx");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }
}
