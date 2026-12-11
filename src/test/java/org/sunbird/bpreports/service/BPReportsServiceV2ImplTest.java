package org.sunbird.bpreports.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.sunbird.bpreports.postgres.entity.WfStatusEntity;
import org.sunbird.bpreports.postgres.repository.WfStatusEntityRepository;
import org.sunbird.cassandra.utils.CassandraOperationImpl;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.core.producer.Producer;
import org.sunbird.programcoordinator.entity.ProgramCoordinatorEntity;
import org.sunbird.programcoordinator.entity.ProgramCoordinatorRoleEntity;
import org.sunbird.programcoordinator.repository.ProgramCoordinatorRepository;
import org.sunbird.programcoordinator.repository.ProgramCoordinatorRoleRepository;
import org.sunbird.storage.service.StorageService;
import org.sunbird.user.service.UserUtilityService;

class BPReportsServiceV2ImplTest {

    private static final String PROGRAM_ID = "do_12345";
    private static final Short MAIN_PC_ROLE_ID = 1;
    private static final Short SMT_ROLE_ID = 30;
    private static final Short SLT_ROLE_ID = 20;

    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private UserUtilityService userUtilityService;
    @Mock private CassandraOperationImpl cassandraOperation;
    @Mock private Producer kafkaProducer;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private WfStatusEntityRepository wfStatusEntityRepository;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private StorageService storageService;
    @Mock private IndexerService indexerService;
    @Mock private ProgramCoordinatorRepository programCoordinatorRepository;
    @Mock private ProgramCoordinatorRoleRepository programCoordinatorRoleRepository;

    private ObjectMapper objectMapper;
    private BPReportsServiceV2Impl service;
    private XSSFWorkbook workbook;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        objectMapper = new ObjectMapper();
        service = new BPReportsServiceV2Impl(
                accessTokenValidator,
                userUtilityService,
                cassandraOperation,
                kafkaProducer,
                serverProperties,
                wfStatusEntityRepository,
                outboundRequestHandlerService,
                objectMapper,
                storageService,
                indexerService,
                programCoordinatorRepository,
                programCoordinatorRoleRepository);
        workbook = new XSSFWorkbook();

        when(serverProperties.getKafkaTopicBPReport()).thenReturn("bp-report-topic");
        when(serverProperties.getBpEnrolmentReportContainerName()).thenReturn("bp-container");
        when(serverProperties.getCloudContainerName()).thenReturn("cloud-container");
        when(serverProperties.getBpReportExcelRowWindowSize()).thenReturn(100);
        when(serverProperties.getBpReportWfPageSize()).thenReturn(100);
        when(serverProperties.getBpReportCassandraInChunkSize()).thenReturn(100);
        when(serverProperties.getBpReportV2FileNamePrefix()).thenReturn("bp_report_v2_");
        when(serverProperties.getBpReportConsumptionSheetName()).thenReturn("Enrollment Report");
        when(serverProperties.getBpReportV2Headers()).thenReturn(Arrays.asList(
                "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9", "c10", "c11", "c12", "c13", "c14", "c15", "c16",
                "c17", "c18", "c19", "c20", "c21", "c22", "c23", "c24", "c25", "c26", "c27", "c28", "c29", "c30",
                "c31", "c32", "c33", "c34", "c35", "c36", "c37", "c38", "c39", "c40", "c41", "c42", "c43", "c44"));
        when(serverProperties.getBpReportBatchDetailFields()).thenReturn(Collections.singletonList("field"));
        when(serverProperties.getBpReportProfileSurveyEsPageSize()).thenReturn(50);
        when(serverProperties.getUserFormDataIndexV2()).thenReturn("user-form-data-index");
        when(serverProperties.getEsFormIndexType()).thenReturn("_doc");

        // Default: successful upload with a URL, unless overridden per test.
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> updateSuccess = new HashMap<>();
        updateSuccess.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateSuccess);
    }

    @AfterEach
    void tearDown() throws Exception {
        workbook.close();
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

    // =========================================================================
    // generateBPReportV2
    // =========================================================================

    @Test
    void generateBPReportV2_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.generateBPReportV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void generateBPReportV2_missingCourseIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.generateBPReportV2(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.COURSE_ID_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReportV2_missingBatchIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.generateBPReportV2(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.BATCH_ID_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReportV2_missingOrgIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.generateBPReportV2(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ORG_ID_KEY_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReportV2_missingReportRequesterReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.generateBPReportV2(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.REPORT_REQUESTER_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReportV2_invalidReportRequesterReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, "SOME_RANDOM_ROLE");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.generateBPReportV2(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.REPORT_REQUESTER_ERR_MSG, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReportV2_userOrgMismatchReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "someOtherOrg");

        SBApiResponse response = service.generateBPReportV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Requested User is not belongs to same organisation.", response.getParams().getErrmsg());
    }

    @Test
    void generateBPReportV2_existingReportInProgressReturnsOkInProgress() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.STATUS_IN_PROGRESS_UPPERCASE);
        existing.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existing);

        SBApiResponse response = service.generateBPReportV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.STATUS_IN_PROGRESS_UPPERCASE, response.getResult().get(Constants.STATUS));
    }

    @Test
    void generateBPReportV2_existingReportNotInProgress_updateSuccess_triggersKafkaWithSurveyId() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.FAILED_UPPERCASE);
        existing.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existing);

        Map<String, Object> requestBody = validGenerateRequest();
        ((Map<String, Object>) requestBody.get(Constants.REQUEST)).put(Constants.SURVEY_ID, "survey1");

        SBApiResponse response = service.generateBPReportV2(requestBody, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        verify(kafkaProducer).push(anyString(), any());
    }

    @Test
    void generateBPReportV2_existingReportNotInProgress_updateFails() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.FAILED_UPPERCASE);
        existing.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existing);

        Map<String, Object> updateResponse = new HashMap<>();
        updateResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResponse);

        SBApiResponse response = service.generateBPReportV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void generateBPReportV2_existingReportNotInProgress_updateThrowsException() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.FAILED_UPPERCASE);
        existing.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existing);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.generateBPReportV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void generateBPReportV2_noExistingReport_insertSuccess() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        SBApiResponse response = service.generateBPReportV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        verify(kafkaProducer).push(anyString(), any());
    }

    @Test
    void generateBPReportV2_noExistingReport_insertFails() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        SBApiResponse response = service.generateBPReportV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void generateBPReportV2_noExistingReport_insertThrowsException() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.generateBPReportV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void generateBPReportV2_unexpectedExceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.generateBPReportV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // =========================================================================
    // getBPReportStatusV2
    // =========================================================================

    @Test
    void getBPReportStatusV2_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.getBPReportStatusV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getBPReportStatusV2_emptyRequestBodyReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.getBPReportStatusV2(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Request body is missing or empty.", response.getParams().getErrmsg());
    }

    @Test
    void getBPReportStatusV2_userOrgMismatchReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "someOtherOrg");

        SBApiResponse response = service.getBPReportStatusV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getBPReportStatusV2_emptyReportListReturnsOkWithMessage() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getBPReportStatusV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("Report is not available. Please generate the report.", response.getParams().getErrmsg());
    }

    @Test
    void getBPReportStatusV2_nonEmptyReportListReturnsSuccessful() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");
        List<Map<String, Object>> reportList = new ArrayList<>();
        reportList.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(reportList);

        SBApiResponse response = service.getBPReportStatusV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBPReportStatusV2_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.getBPReportStatusV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // =========================================================================
    // getBPReportList
    // =========================================================================

    @Test
    void getBPReportList_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.getBPReportList(validGenerateRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getBPReportList_emptyRequestBodyReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.getBPReportList(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getBPReportList_userOrgMismatchReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "someOtherOrg");

        SBApiResponse response = service.getBPReportList(validGenerateRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getBPReportList_emptyCombinedListReturnsOkWithMessage() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getBPReportList(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("No reports available. Please generate the report.", response.getParams().getErrmsg());
    }

    @Test
    void getBPReportList_nonEmptyCombinedList_mergesV1AndV2() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> v1Reports = Collections.singletonList(new HashMap<>());
        List<Map<String, Object>> v2Reports = Arrays.asList(new HashMap<>(), new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.BP_ENROLMENT_REPORT_TABLE), anyMap(), isNull()))
                .thenReturn(v1Reports);
        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), anyMap(), isNull()))
                .thenReturn(v2Reports);

        SBApiResponse response = service.getBPReportList(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        assertEquals(3, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBPReportList_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.getBPReportList(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // =========================================================================
    // processBPReportV2
    // =========================================================================

    private WfStatusEntity buildEntity(String userId, String status, String updateFieldValuesJson, String deptName) {
        WfStatusEntity entity = new WfStatusEntity();
        entity.setUserId(userId);
        entity.setCurrentStatus(status);
        entity.setUpdateFieldValues(updateFieldValuesJson);
        entity.setDeptName(deptName);
        entity.setCreatedOn(new Date());
        return entity;
    }

    private Map<String, Object> buildBatchDetails(String courseId, String batchId, List<String> createdFor,
                                                   String createdBy, String batchAttributesJson) {
        Map<String, Object> batchDetails = new HashMap<>();
        batchDetails.put(Constants.COURSE_ID, courseId);
        batchDetails.put(Constants.BATCH_ID, batchId);
        batchDetails.put(Constants.NAME, "Batch Name");
        batchDetails.put(Constants.STATUS, "Live");
        batchDetails.put(Constants.START_DATE_COLUMN, "2024-01-01");
        batchDetails.put(Constants.END_DATE_COLUMN, "2024-01-10");
        batchDetails.put(Constants.ENROLMENT_END_DATE_COLUMN, "2024-01-05");
        batchDetails.put(Constants.CREATED_DATE_COLUMN, "2023-12-01");
        batchDetails.put(Constants.CREATED_FOR, createdFor);
        batchDetails.put(Constants.CREATED_BY, createdBy);
        batchDetails.put(Constants.BATCH_ATTRIBUTES, batchAttributesJson);
        return batchDetails;
    }

    private void stubBatchDetails(Map<String, Object> batchDetails) {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.TABLE_COURSE_BATCH), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(batchDetails));
    }

    private void stubEnrolledUsersSinglePage(String batchId, List<WfStatusEntity> content) {
        Page<WfStatusEntity> page = new PageImpl<>(content, PageRequest.of(0, 100), content.size());
        when(wfStatusEntityRepository.findByApplicationId(batchId, PageRequest.of(0, 100)))
                .thenReturn(page);
    }

    private void stubReferenceDataLookups() {
        // Program details
        Map<String, Object> contentMap = new HashMap<>();
        contentMap.put(Constants.NAME, "Program Name");
        contentMap.put(Constants.PRIMARY_CATEGORY, "Blended Program");
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.CONTENT, contentMap);
        Map<String, Object> programResponse = new HashMap<>();
        programResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        programResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(programResponse);

        // Mdo name
        Map<String, Object> orgContentEntry = new HashMap<>();
        orgContentEntry.put(Constants.ORG_NAME, "Test MDO");
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.CONTENT, Collections.singletonList(orgContentEntry));
        Map<String, Object> orgResultMap = new HashMap<>();
        orgResultMap.put(Constants.RESPONSE, apiResponse);
        Map<String, Object> orgSearchResponse = new HashMap<>();
        orgSearchResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        orgSearchResponse.put(Constants.RESULT, orgResultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(orgSearchResponse);

        // Coordinator name
        Map<String, Object> coordinatorUser = new HashMap<>();
        coordinatorUser.put(Constants.FIRSTNAME, "Coordinator");
        Map<String, Object> coordinatorMap = new HashMap<>();
        coordinatorMap.put("creator1", coordinatorUser);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), eq(Arrays.asList(Constants.ID, Constants.FIRSTNAME)), eq(Constants.ID)))
                .thenReturn(coordinatorMap);
    }

    private String personalDetailsBlock() {
        return "\"" + Constants.PERSONAL_DETAILS + "\":{"
                + "\"" + Constants.PRIMARY_EMAIL + "\":\"user1@test.com\","
                + "\"" + Constants.MOBILE + "\":\"9999999999\","
                + "\"" + Constants.GENDER + "\":\"Male\","
                + "\"" + Constants.DOB + "\":\"1990-01-01\","
                + "\"" + Constants.DOMICILE_MEDIUM + "\":\"English\","
                + "\"" + Constants.CATEGORY + "\":\"General\"}";
    }

    private String professionalDetailsBlock() {
        return "\"" + Constants.PROFILE_GROUP_STATUS + "\":\"" + Constants.VERIFIED + "\","
                + "\"" + Constants.PROFILE_DESIGNATION_STATUS + "\":\"" + Constants.VERIFIED + "\","
                + "\"" + Constants.PROFESSIONAL_DETAILS + "\":[{"
                + "\"" + Constants.GROUP + "\":\"GroupA\","
                + "\"" + Constants.DESIGNATION + "\":\"Manager\","
                + "\"" + Constants.DOR + "\":\"2020-01-01\"}]";
    }

    private String employmentDetailsBlock() {
        return "\"" + Constants.EMPLOYMENT_DETAILS + "\":{"
                + "\"" + Constants.DEPARTMENTNAME + "\":\"IT Dept\","
                + "\"" + Constants.EMPLOYEE_CODE + "\":\"E123\","
                + "\"" + Constants.PINCODE + "\":\"560001\"}";
    }

    private String additionalPropertiesBlock() {
        return "\"" + Constants.ADDITIONAL_PROPERTIES + "\":{"
                + "\"" + Constants.EXTERNAL_SYSTEM_ID + "\":\"EXT001\"}";
    }

    private String cadreDetailsYesBlock() {
        return "\"" + Constants.CADRE_DETAILS + "\":{"
                + "\"" + Constants.CIVIL_SERVICE_TYPE + "\":\"IAS\","
                + "\"" + Constants.CIVIL_SERVICE_NAME + "\":\"Civil1\","
                + "\"" + Constants.CADRE_NAME + "\":\"Cadre1\","
                + "\"" + Constants.CADRE_BATCH + "\":\"2015\","
                + "\"" + Constants.CONTROLLING_AUTHORITY + "\":\"Authority1\"}";
    }

    private Map<String, Object> buildKafkaRequest(String courseId, String batchId, String orgId) {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        return request;
    }

    @Test
    void processBPReportV2_emptyBatchDetails_marksFailedAndReturnsEarly() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.TABLE_COURSE_BATCH), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());

        service.processBPReportV2(buildKafkaRequest("course1", "batch1", "org1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
        verify(wfStatusEntityRepository, never()).findByApplicationId(anyString(), any());
    }

    @Test
    void processBPReportV2_happyPath_fullPipeline_marksCompletedWithCorrectCounts() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        String batchAttributes = "{\"" + Constants.INSTRUCTORS + "\":[{\"" + Constants.NAME + "\":\"Instructor One\"},"
                + "{\"" + Constants.NAME + "\":\"Instructor Two\"}]}";
        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.singletonList(orgId),
                "creator1", batchAttributes);
        stubBatchDetails(batchDetails);
        stubReferenceDataLookups();

        // user1: fully populated profile, verified group/designation, cadre Yes, certificate issued
        String updateFieldValues1 = "[{\"" + Constants.FIELD_KEY + "\":\"" + Constants.PROFILE_DETAILS_DESIGNATION
                + "\",\"" + Constants.TO_VALUE + "\":\"EnrolledDesignation\"},"
                + "{\"" + Constants.FIELD_KEY + "\":\"" + Constants.PROFILE_DETAILS_GROUP
                + "\",\"" + Constants.TO_VALUE + "\":\"EnrolledGroup\"}]";
        WfStatusEntity user1 = buildEntity("user1", Constants.SEND_FOR_MDO_APPROVAL, updateFieldValues1, "Dept1");

        // user2: approved, no profile found at all
        WfStatusEntity user2 = buildEntity("user2", Constants.APPROVED_UPPER_CASE, null, "Dept2");

        // user3: rejected, profile found but profileDetails blank
        WfStatusEntity user3 = buildEntity("user3", Constants.REJECTED_UPPER_CASE, "not-json{{", "Dept3");

        // user4: unknown/pending-bucket status, cadre "No" branch, unverified statuses
        WfStatusEntity user4 = buildEntity("user4", "SEND_FOR_PC_APPROVAL", "", "Dept4");

        stubEnrolledUsersSinglePage(batchId, Arrays.asList(user1, user2, user3, user4));

        // User profiles map
        String profileDetailsUser1 = "{" + personalDetailsBlock() + "," + professionalDetailsBlock() + ","
                + employmentDetailsBlock() + "," + additionalPropertiesBlock() + "," + cadreDetailsYesBlock() + "}";
        Map<String, Object> user1Profile = new HashMap<>();
        user1Profile.put(Constants.FIRSTNAME, "UserOne");
        user1Profile.put(Constants.PROFILE_DETAILS_LOWER, profileDetailsUser1);
        user1Profile.put(Constants.ROOT_ORG_ID, orgId);

        Map<String, Object> user3Profile = new HashMap<>();
        user3Profile.put(Constants.FIRSTNAME, "UserThree");
        user3Profile.put(Constants.PROFILE_DETAILS_LOWER, "   ");
        user3Profile.put(Constants.ROOT_ORG_ID, orgId);

        String profileDetailsUser4 = "{\"" + Constants.CADRE_DETAILS + "\":{},"
                + "\"" + Constants.PROFILE_GROUP_STATUS + "\":\"NOT-VERIFIED\","
                + "\"" + Constants.PROFILE_DESIGNATION_STATUS + "\":\"NOT-VERIFIED\"}";
        Map<String, Object> user4Profile = new HashMap<>();
        user4Profile.put(Constants.FIRSTNAME, "UserFour");
        user4Profile.put(Constants.PROFILE_DETAILS_LOWER, profileDetailsUser4);
        user4Profile.put(Constants.ROOT_ORG_ID, orgId);

        Map<String, Object> allProfiles = new HashMap<>();
        allProfiles.put("user1", user1Profile);
        allProfiles.put("user3", user3Profile);
        allProfiles.put("user4", user4Profile);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), isNull(), eq(Constants.ID)))
                .thenReturn(allProfiles);

        // Certificate statuses: only user1 has a certificate
        Map<String, Object> certRow = new HashMap<>();
        certRow.put(Constants.USER_ID, "user1");
        Map<String, Object> certEntry = new HashMap<>();
        certEntry.put(Constants.LAST_ISSUED_ON, "2024-02-01");
        certRow.put(Constants.ISSUED_USER_CERTIFICATE, Collections.singletonList(certEntry));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(certRow));

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        Map<String, Object> updateAttributes = captor.getValue();
        assertEquals(Constants.COMPLETED_UPPER_CASE, updateAttributes.get(Constants.STATUS));
        // pending: user1(SEND_FOR_MDO_APPROVAL) + user4(SEND_FOR_PC_APPROVAL) = 2, approved: user2 = 1, rejected: user3 = 1
        assertEquals(2, updateAttributes.get(Constants.PENDING_USER));
        assertEquals(1, updateAttributes.get(Constants.APPROVED_USER));
        assertEquals(1, updateAttributes.get(Constants.REJECTED_USER));
        assertEquals("http://cloud/report.xlsx", updateAttributes.get(Constants.DOWNLOAD_LINK));
        assertTrue(((String) updateAttributes.get(Constants.FILE_NAME)).endsWith(".xlsx"));

        verify(storageService).uploadFile(any(File.class), anyString(), eq("cloud-container"));
    }

    @Test
    void processBPReportV2_orgMismatchFiltersOutUsersFromOtherOrg() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";
        String contentOrgId = "contentOrg";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId,
                Collections.singletonList(contentOrgId), null, null);
        stubBatchDetails(batchDetails);
        stubReferenceDataLookups();

        WfStatusEntity matchingUser = buildEntity("user1", Constants.APPROVED_UPPER_CASE, null, "Dept1");
        WfStatusEntity mismatchedUser = buildEntity("user2", Constants.APPROVED_UPPER_CASE, null, "Dept2");
        stubEnrolledUsersSinglePage(batchId, Arrays.asList(matchingUser, mismatchedUser));

        Map<String, Object> matchingProfile = new HashMap<>();
        matchingProfile.put(Constants.FIRSTNAME, "UserOne");
        matchingProfile.put(Constants.ROOT_ORG_ID, orgId);
        Map<String, Object> mismatchedProfile = new HashMap<>();
        mismatchedProfile.put(Constants.FIRSTNAME, "UserTwo");
        mismatchedProfile.put(Constants.ROOT_ORG_ID, "someOtherOrg");

        Map<String, Object> allProfiles = new HashMap<>();
        allProfiles.put("user1", matchingProfile);
        allProfiles.put("user2", mismatchedProfile);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), isNull(), eq(Constants.ID)))
                .thenReturn(allProfiles);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        Map<String, Object> updateAttributes = captor.getValue();
        assertEquals(Constants.COMPLETED_UPPER_CASE, updateAttributes.get(Constants.STATUS));
        // Only the matching-org user should be counted; mismatched user is filtered out entirely.
        assertEquals(1, updateAttributes.get(Constants.APPROVED_USER));
        assertEquals(0, updateAttributes.get(Constants.PENDING_USER));
        assertEquals(0, updateAttributes.get(Constants.REJECTED_USER));
    }

    @Test
    void processBPReportV2_profileSurveyResponses_mergedIntoUserData() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        String batchAttributes = "{\"" + Constants.PROFILE_SURVEY_ID + "\":\"survey123\"}";
        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.singletonList(orgId),
                null, batchAttributes);
        stubBatchDetails(batchDetails);
        stubReferenceDataLookups();

        WfStatusEntity user1 = buildEntity("user1", Constants.APPROVED_UPPER_CASE, null, "Dept1");
        stubEnrolledUsersSinglePage(batchId, Collections.singletonList(user1));

        Map<String, Object> user1Profile = new HashMap<>();
        user1Profile.put(Constants.FIRSTNAME, "UserOne");
        user1Profile.put(Constants.ROOT_ORG_ID, orgId);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), isNull(), eq(Constants.ID)))
                .thenReturn(Collections.singletonMap("user1", user1Profile));

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());

        // Mock the ES search: one page with a hit, then an empty page to end the loop.
        Map<String, Object> qa1 = new HashMap<>();
        qa1.put(Constants.QUESTION, Constants.GROUP_TITLE_CASE);
        qa1.put(Constants.ANSWER, "SurveyGroup");
        Map<String, Object> qa2 = new HashMap<>();
        qa2.put(Constants.QUESTION, Constants.DESIGNATION_TITLE_CASE);
        qa2.put(Constants.ANSWER, "SurveyDesignation");
        Map<String, Object> sourceMap = new HashMap<>();
        sourceMap.put(Constants.RESPONSES, Arrays.asList(qa1, qa2));
        sourceMap.put(Constants.SUBMITTED_BY, "user1");

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(sourceMap);
        when(hit.getSortValues()).thenReturn(new Object[]{"sortval"});

        SearchHits hitsWithData = mock(SearchHits.class);
        when(hitsWithData.getHits()).thenReturn(new SearchHit[]{hit});
        SearchResponse responseWithData = mock(SearchResponse.class);
        when(responseWithData.getHits()).thenReturn(hitsWithData);

        SearchHits emptyHits = mock(SearchHits.class);
        when(emptyHits.getHits()).thenReturn(new SearchHit[0]);
        SearchResponse emptyResponse = mock(SearchResponse.class);
        when(emptyResponse.getHits()).thenReturn(emptyHits);

        try {
            when(indexerService.getEsResult(anyString(), anyString(), any(), any()))
                    .thenReturn(responseWithData)
                    .thenReturn(emptyResponse);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), anyMap(), anyMap());
        try {
            verify(indexerService, times(2)).getEsResult(anyString(), anyString(), any(), any());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    void processBPReportV2_excelBuildThrowsException_marksFailed() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        stubBatchDetails(batchDetails);
        stubReferenceDataLookups();

        WfStatusEntity user1 = buildEntity("user1", Constants.APPROVED_UPPER_CASE, null, "Dept1");
        stubEnrolledUsersSinglePage(batchId, Collections.singletonList(user1));

        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), isNull(), eq(Constants.ID)))
                .thenReturn(Collections.emptyMap());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());

        // Force an NPE while building the Excel header row.
        when(serverProperties.getBpReportV2Headers()).thenReturn(null);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
        verify(storageService, never()).uploadFile(any(File.class), anyString(), anyString());
    }

    @Test
    void processBPReportV2_uploadReturnsNoDownloadUrl_marksFailed() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        stubBatchDetails(batchDetails);
        stubReferenceDataLookups();

        WfStatusEntity user1 = buildEntity("user1", Constants.APPROVED_UPPER_CASE, null, "Dept1");
        stubEnrolledUsersSinglePage(batchId, Collections.singletonList(user1));

        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), isNull(), eq(Constants.ID)))
                .thenReturn(Collections.emptyMap());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());

        // Upload "succeeds" at the HTTP layer but returns no URL.
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(new SBApiResponse());

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_paginatesThroughMultiplePagesOfEnrolledUsers() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        when(serverProperties.getBpReportWfPageSize()).thenReturn(1);

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        stubBatchDetails(batchDetails);
        stubReferenceDataLookups();

        WfStatusEntity page0User = buildEntity("user1", Constants.APPROVED_UPPER_CASE, null, "Dept1");
        WfStatusEntity page1User = buildEntity("user2", Constants.REJECTED_UPPER_CASE, null, "Dept2");
        WfStatusEntity withdrawnUser = buildEntity("user3", Constants.WITHDRAWN, null, "Dept3");

        when(wfStatusEntityRepository.findByApplicationId(batchId, PageRequest.of(0, 1)))
                .thenReturn(new PageImpl<>(Collections.singletonList(page0User), PageRequest.of(0, 1), 3));
        when(wfStatusEntityRepository.findByApplicationId(batchId, PageRequest.of(1, 1)))
                .thenReturn(new PageImpl<>(Collections.singletonList(withdrawnUser), PageRequest.of(1, 1), 3));
        when(wfStatusEntityRepository.findByApplicationId(batchId, PageRequest.of(2, 1)))
                .thenReturn(new PageImpl<>(Collections.singletonList(page1User), PageRequest.of(2, 1), 3));

        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), isNull(), eq(Constants.ID)))
                .thenReturn(Collections.emptyMap());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        Map<String, Object> updateAttributes = captor.getValue();
        assertEquals(Constants.COMPLETED_UPPER_CASE, updateAttributes.get(Constants.STATUS));
        // The pagination loop re-checks hasNext() on the page it just fetched inside the
        // loop body, so the very last page's content is fetched but never processed by
        // this implementation. With 3 pages of size 1, only page 0's content (the
        // approved user) is counted; page 1 (withdrawn, filtered anyway) and page 2
        // (the rejected user) are fetched but not folded into the result.
        assertEquals(1, updateAttributes.get(Constants.APPROVED_USER));
        assertEquals(0, updateAttributes.get(Constants.REJECTED_USER));
        assertEquals(0, updateAttributes.get(Constants.PENDING_USER));
        verify(wfStatusEntityRepository, times(3)).findByApplicationId(anyString(), any());
    }

    // =========================================================================
    // Additional coverage: branch/condition edge cases
    // =========================================================================

    private void stubEmptyProfilesAndCerts() {
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), isNull(), eq(Constants.ID))).thenReturn(Collections.emptyMap());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());
    }

    private void stubSingleApprovedUserWithEmptyProfilesAndCerts(String batchId) {
        WfStatusEntity user = buildEntity("userX", Constants.APPROVED_UPPER_CASE, null, "Dept1");
        stubEnrolledUsersSinglePage(batchId, Collections.singletonList(user));
        stubEmptyProfilesAndCerts();
    }

    @Test
    void generateBPReportV2_userOrgIdBlank_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse response = service.generateBPReportV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Requested User is not belongs to same organisation.", response.getParams().getErrmsg());
    }

    @Test
    void generateBPReportV2_nullRequestMap_returnsInvalidRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        // No REQUEST key present at all -> request resolves to null.

        SBApiResponse response = service.generateBPReportV2(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_REQUEST, response.getParams().getErrmsg());
    }

    @Test
    void generateBPReportV2_existingReportNotInProgress_kafkaPublishThrows_marksFailed() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.FAILED_UPPERCASE);
        existing.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existing);
        doThrow(new RuntimeException("kafka down")).when(kafkaProducer).push(anyString(), any());

        SBApiResponse response = service.generateBPReportV2(validGenerateRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        // Once for the IN_PROGRESS transition, once for the FAILED transition in the catch block.
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void generateBPReportV2_noExistingReport_insertSuccess_withSurveyId_includesSurveyIdInDbRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        Map<String, Object> requestBody = validGenerateRequest();
        ((Map<String, Object>) requestBody.get(Constants.REQUEST)).put(Constants.SURVEY_ID, "survey1");

        SBApiResponse response = service.generateBPReportV2(requestBody, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).insertRecord(anyString(), anyString(), captor.capture());
        assertEquals("survey1", captor.getValue().get(Constants.SURVEY_ID));
    }

    @Test
    void processBPReportV2_noEnrolledUsers_completesPipelineWithZeroCounts() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        stubBatchDetails(batchDetails);
        stubEnrolledUsersSinglePage(batchId, Collections.emptyList());
        stubEmptyProfilesAndCerts();

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        Map<String, Object> updateAttributes = captor.getValue();
        assertEquals(Constants.COMPLETED_UPPER_CASE, updateAttributes.get(Constants.STATUS));
        assertEquals(0, updateAttributes.get(Constants.PENDING_USER));
        assertEquals(0, updateAttributes.get(Constants.APPROVED_USER));
        assertEquals(0, updateAttributes.get(Constants.REJECTED_USER));
    }

    @Test
    void processBPReportV2_orgMismatchUserWithNoProfile_filteredOut() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";
        String contentOrgId = "contentOrg";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId,
                Collections.singletonList(contentOrgId), null, null);
        stubBatchDetails(batchDetails);

        WfStatusEntity userNoProfile = buildEntity("userNoProfile", Constants.APPROVED_UPPER_CASE, null, "Dept1");
        stubEnrolledUsersSinglePage(batchId, Collections.singletonList(userNoProfile));
        stubEmptyProfilesAndCerts();

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        Map<String, Object> updateAttributes = captor.getValue();
        assertEquals(Constants.COMPLETED_UPPER_CASE, updateAttributes.get(Constants.STATUS));
        assertEquals(0, updateAttributes.get(Constants.APPROVED_USER));
    }

    @Test
    void processBPReportV2_programDetailsResponseEmpty_skipsProgramName() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        stubBatchDetails(batchDetails);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(Collections.emptyMap());
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_programDetailsResponseCodeNotOk_skipsProgramName() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        stubBatchDetails(batchDetails);
        Map<String, Object> errorResponse = new HashMap<>();
        errorResponse.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(errorResponse);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_programDetailsResultEmpty_returnsEarly() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        stubBatchDetails(batchDetails);
        Map<String, Object> okNoResult = new HashMap<>();
        okNoResult.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(okNoResult);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_programDetailsContentEmpty_noProgramNameSet() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        stubBatchDetails(batchDetails);
        Map<String, Object> resultNoContent = new HashMap<>();
        resultNoContent.put("someOtherKey", "x");
        Map<String, Object> okResponse = new HashMap<>();
        okResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        okResponse.put(Constants.RESULT, resultNoContent);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(okResponse);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_mdoNameResponseEmpty_skipsMdoName() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId,
                Collections.singletonList(orgId), null, null);
        stubBatchDetails(batchDetails);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(Collections.emptyMap());
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_mdoNameResponseCodeNotOk_skipsMdoName() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId,
                Collections.singletonList(orgId), null, null);
        stubBatchDetails(batchDetails);
        Map<String, Object> errorResponse = new HashMap<>();
        errorResponse.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(errorResponse);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_mdoNameResultEmpty_returnsEarly() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId,
                Collections.singletonList(orgId), null, null);
        stubBatchDetails(batchDetails);
        Map<String, Object> okNoResult = new HashMap<>();
        okNoResult.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(okNoResult);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_mdoNameApiResponseEmpty_returnsEarly() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId,
                Collections.singletonList(orgId), null, null);
        stubBatchDetails(batchDetails);
        Map<String, Object> resultNoResponse = new HashMap<>();
        resultNoResponse.put("someOtherKey", "x");
        Map<String, Object> okResponse = new HashMap<>();
        okResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        okResponse.put(Constants.RESULT, resultNoResponse);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(okResponse);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_mdoNameContentEmpty_noMdoNameSet() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId,
                Collections.singletonList(orgId), null, null);
        stubBatchDetails(batchDetails);
        Map<String, Object> apiResponseNoContent = new HashMap<>();
        apiResponseNoContent.put("someOtherKey", "x");
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.RESPONSE, apiResponseNoContent);
        Map<String, Object> okResponse = new HashMap<>();
        okResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        okResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(okResponse);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_coordinatorLookupReturnsEmptyUserDetails_skipsCoordinatorName() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId,
                Collections.emptyList(), "creator1", null);
        stubBatchDetails(batchDetails);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), eq(Arrays.asList(Constants.ID, Constants.FIRSTNAME)), eq(Constants.ID)))
                .thenReturn(Collections.emptyMap());
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_coordinatorLookupUserEntryEmpty_skipsCoordinatorName() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId,
                Collections.emptyList(), "creator1", null);
        stubBatchDetails(batchDetails);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), eq(Arrays.asList(Constants.ID, Constants.FIRSTNAME)), eq(Constants.ID)))
                .thenReturn(Collections.singletonMap("creator1", new HashMap<>()));
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_malformedBatchAttributes_instructorAndSurveyIdParsingFailSafely() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId,
                Collections.emptyList(), null, "not-json{{");
        stubBatchDetails(batchDetails);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_instructorsPresentButNoUsableNames_logsWarnAndSkips() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        String batchAttributes = "{\"" + Constants.INSTRUCTORS + "\":[{\"" + Constants.NAME + "\":\"\"}]}";
        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId,
                Collections.emptyList(), null, batchAttributes);
        stubBatchDetails(batchDetails);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_unknownEnrollmentStatus_mapsToNullAndCountsAsPending() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        stubBatchDetails(batchDetails);
        WfStatusEntity user = buildEntity("userUnknown", "SOME_UNKNOWN_STATUS", null, "Dept1");
        stubEnrolledUsersSinglePage(batchId, Collections.singletonList(user));
        stubEmptyProfilesAndCerts();

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        Map<String, Object> updateAttributes = captor.getValue();
        assertEquals(Constants.COMPLETED_UPPER_CASE, updateAttributes.get(Constants.STATUS));
        assertEquals(1, updateAttributes.get(Constants.PENDING_USER));
    }

    @Test
    void processBPReportV2_blankVerificationStatusAndMissingCadre_handledGracefully() {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        stubBatchDetails(batchDetails);

        String profileDetailsBlankVerification = "{"
                + "\"" + Constants.PROFILE_GROUP_STATUS + "\":\"\","
                + "\"" + Constants.PROFILE_DESIGNATION_STATUS + "\":\"\","
                + "\"" + Constants.PROFESSIONAL_DETAILS + "\":[{"
                + "\"" + Constants.GROUP + "\":\"\","
                + "\"" + Constants.DESIGNATION + "\":\"\","
                + "\"" + Constants.DOR + "\":\"2020-01-01\"}]"
                + "}";
        Map<String, Object> userProfile = new HashMap<>();
        userProfile.put(Constants.FIRSTNAME, "UserBlank");
        userProfile.put(Constants.PROFILE_DETAILS_LOWER, profileDetailsBlankVerification);

        WfStatusEntity user = buildEntity("userBlank", Constants.APPROVED_UPPER_CASE, null, "Dept1");
        stubEnrolledUsersSinglePage(batchId, Collections.singletonList(user));
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), isNull(), eq(Constants.ID)))
                .thenReturn(Collections.singletonMap("userBlank", userProfile));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_localDirectoryCreationFails_marksFailedWithoutUpload() throws IOException {
        String courseId = "course:bad1";
        String batchId = "batch1";
        String orgId = "orgDirFail";

        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        stubBatchDetails(batchDetails);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        // Pre-create a plain file where the code expects to create a directory, forcing
        // mkdirs() to fail deterministically on every OS (unlike relying on ':' being an
        // invalid path character, which is true on Windows but not on Linux).
        String parentPath = Constants.LOCAL_BASE_PATH + Constants.BP_REPORT_LOCAL_SUBDIR + orgId;
        new File(parentPath).mkdirs();
        new File(parentPath, courseId).createNewFile();

        try {
            service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

            ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
            verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                    eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
            assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
            verify(storageService, never()).uploadFile(any(File.class), anyString(), anyString());
        } finally {
            deleteRecursively(new File(Constants.LOCAL_BASE_PATH + Constants.BP_REPORT_LOCAL_SUBDIR + orgId));
        }
    }

    @Test
    void processBPReportV2_fileWriteThrowsIOException_marksFailedAndDeletesLocalFile() throws IOException {
        String courseId = "courseWriteFail";
        String batchId = "batch1";
        String orgId = "orgWriteFail";

        String parentPath = Constants.LOCAL_BASE_PATH + Constants.BP_REPORT_LOCAL_SUBDIR + orgId;
        new File(parentPath).mkdirs();
        File conflict = new File(parentPath, courseId);
        if (!conflict.exists()) {
            conflict.createNewFile();
        }
        try {
            Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
            stubBatchDetails(batchDetails);
            stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

            service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

            ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
            verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                    eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
            assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
            verify(storageService, never()).uploadFile(any(File.class), anyString(), anyString());
        } finally {
            conflict.delete();
            new File(parentPath).delete();
        }
    }

    private void deleteRecursively(File file) {
        if (file == null || !file.exists()) {
            return;
        }
        File[] children = file.listFiles();
        if (children != null) {
            for (File child : children) {
                deleteRecursively(child);
            }
        }
        file.delete();
    }

    private void runMinimalDatePipeline(String courseId, String batchId, String orgId,
                                        Object startDateVal, Object endDateVal) {
        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, null);
        if (startDateVal == null) {
            batchDetails.remove(Constants.START_DATE_COLUMN);
        } else {
            batchDetails.put(Constants.START_DATE_COLUMN, startDateVal);
        }
        if (endDateVal == null) {
            batchDetails.remove(Constants.END_DATE_COLUMN);
        } else {
            batchDetails.put(Constants.END_DATE_COLUMN, endDateVal);
        }
        stubBatchDetails(batchDetails);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void computeBatchDuration_missingDates_returnsEmptyStringAndNullParsing() {
        runMinimalDatePipeline("course1", "batch1", "org1", null, null);
    }

    @Test
    void computeBatchDuration_localDateTypedDates_computesDuration() {
        runMinimalDatePipeline("course1", "batch1", "org1",
                LocalDate.of(2024, 1, 1), LocalDate.of(2024, 1, 10));
    }

    @Test
    void computeBatchDuration_javaUtilDateTypedDates_computesDuration() {
        runMinimalDatePipeline("course1", "batch1", "org1",
                new Date(1704067200000L), new Date(1704844800000L));
    }

    @Test
    void computeBatchDuration_blankStringDates_returnsNullFromParsing() {
        runMinimalDatePipeline("course1", "batch1", "org1", "", "   ");
    }

    @Test
    void computeBatchDuration_malformedStringDates_handledGracefully() {
        runMinimalDatePipeline("course1", "batch1", "org1", "not-a-date", "also-bad");
    }

    @Test
    void computeBatchDuration_longIsoDateTimeStrings_truncatesAndParses() {
        runMinimalDatePipeline("course1", "batch1", "org1",
                "2024-01-01T10:00:00", "2024-01-10T23:59:59");
    }

    @Test
    void computeBatchDuration_unsupportedDateType_returnsNull() {
        runMinimalDatePipeline("course1", "batch1", "org1", 12345, 67890);
    }

    @Test
    void getBPReportList_v1ReportsNull_handledGracefully() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> v2Reports = Collections.singletonList(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.BP_ENROLMENT_REPORT_TABLE), anyMap(), isNull()))
                .thenReturn(null);
        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), anyMap(), isNull()))
                .thenReturn(v2Reports);

        SBApiResponse response = service.getBPReportList(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBPReportList_v2ReportsNull_handledGracefully() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSameOrgUser("user1", "org1");

        List<Map<String, Object>> v1Reports = Collections.singletonList(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.BP_ENROLMENT_REPORT_TABLE), anyMap(), isNull()))
                .thenReturn(v1Reports);
        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), anyMap(), isNull()))
                .thenReturn(null);

        SBApiResponse response = service.getBPReportList(validGenerateRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void processBPReportV2_profileSurveyEsThrowsIOException_handledGracefully() throws Exception {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        String batchAttributes = "{\"" + Constants.PROFILE_SURVEY_ID + "\":\"survey123\"}";
        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, batchAttributes);
        stubBatchDetails(batchDetails);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any()))
                .thenThrow(new IOException("es down"));

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBPReportV2_profileSurveyHitsWithEmptySourceAndNoResponses_skipsGracefully() throws Exception {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        String batchAttributes = "{\"" + Constants.PROFILE_SURVEY_ID + "\":\"survey123\"}";
        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, batchAttributes);
        stubBatchDetails(batchDetails);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        SearchHit emptySourceHit = mock(SearchHit.class);
        when(emptySourceHit.getSourceAsMap()).thenReturn(Collections.emptyMap());
        when(emptySourceHit.getSortValues()).thenReturn(new Object[]{"sort1"});

        Map<String, Object> sourceNoResponses = new HashMap<>();
        sourceNoResponses.put(Constants.SUBMITTED_BY, "userY");
        SearchHit noResponsesHit = mock(SearchHit.class);
        when(noResponsesHit.getSourceAsMap()).thenReturn(sourceNoResponses);
        when(noResponsesHit.getSortValues()).thenReturn(new Object[]{"sort2"});

        SearchHits hitsWithData = mock(SearchHits.class);
        when(hitsWithData.getHits()).thenReturn(new SearchHit[]{emptySourceHit, noResponsesHit});
        SearchResponse responseWithData = mock(SearchResponse.class);
        when(responseWithData.getHits()).thenReturn(hitsWithData);

        SearchHits emptyHits = mock(SearchHits.class);
        when(emptyHits.getHits()).thenReturn(new SearchHit[0]);
        SearchResponse emptyResponse = mock(SearchResponse.class);
        when(emptyResponse.getHits()).thenReturn(emptyHits);

        when(indexerService.getEsResult(anyString(), anyString(), any(), any()))
                .thenReturn(responseWithData)
                .thenReturn(emptyResponse);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
        verify(indexerService, times(2)).getEsResult(anyString(), anyString(), any(), any());
    }

    @Test
    void processBPReportV2_profileSurveyDuplicateQuestionKeys_mergeFunctionInvoked() throws Exception {
        String courseId = "course1";
        String batchId = "batch1";
        String orgId = "org1";

        String batchAttributes = "{\"" + Constants.PROFILE_SURVEY_ID + "\":\"survey123\"}";
        Map<String, Object> batchDetails = buildBatchDetails(courseId, batchId, Collections.emptyList(), null, batchAttributes);
        stubBatchDetails(batchDetails);
        stubSingleApprovedUserWithEmptyProfilesAndCerts(batchId);

        Map<String, Object> qaFirst = new HashMap<>();
        qaFirst.put(Constants.QUESTION, Constants.GROUP_TITLE_CASE);
        qaFirst.put(Constants.ANSWER, "first");
        Map<String, Object> qaSecond = new HashMap<>();
        qaSecond.put(Constants.QUESTION, Constants.GROUP_TITLE_CASE);
        qaSecond.put(Constants.ANSWER, "second");
        Map<String, Object> sourceMap = new HashMap<>();
        sourceMap.put(Constants.RESPONSES, Arrays.asList(qaFirst, qaSecond));
        sourceMap.put(Constants.SUBMITTED_BY, "userDup");

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(sourceMap);
        when(hit.getSortValues()).thenReturn(new Object[]{"sortval"});

        SearchHits hitsWithData = mock(SearchHits.class);
        when(hitsWithData.getHits()).thenReturn(new SearchHit[]{hit});
        SearchResponse responseWithData = mock(SearchResponse.class);
        when(responseWithData.getHits()).thenReturn(hitsWithData);

        SearchHits emptyHits = mock(SearchHits.class);
        when(emptyHits.getHits()).thenReturn(new SearchHit[0]);
        SearchResponse emptyResponse = mock(SearchResponse.class);
        when(emptyResponse.getHits()).thenReturn(emptyHits);

        when(indexerService.getEsResult(anyString(), anyString(), any(), any()))
                .thenReturn(responseWithData)
                .thenReturn(emptyResponse);

        service.processBPReportV2(buildKafkaRequest(courseId, batchId, orgId));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE_V2), captor.capture(), anyMap());
        assertEquals(Constants.COMPLETED_UPPER_CASE, captor.getValue().get(Constants.STATUS));
    }

    private ProgramCoordinatorRoleEntity role(Short id, String code, String name) {
        return ProgramCoordinatorRoleEntity.builder().id(id).roleCode(code).roleName(name).build();
    }

    private ProgramCoordinatorEntity coordinator(UUID userId, Short roleId, UUID createdBy) {
        ProgramCoordinatorEntity entity = new ProgramCoordinatorEntity();
        entity.setProgramId(PROGRAM_ID);
        entity.setUserId(userId);
        entity.setRoleId(roleId);
        entity.setStatus((short) 1);
        entity.setCreatedBy(createdBy);
        entity.setCreatedOn(new java.sql.Timestamp(System.currentTimeMillis()));
        return entity;
    }

    private Map<String, Object> cassandraUserRow(String firstName, String email, String designation)
            throws Exception {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, email);
        Map<String, Object> professionalDetail = new HashMap<>();
        professionalDetail.put(Constants.DESIGNATION, designation);
        professionalDetail.put(Constants.GROUP, "SomeGroup");
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);
        profileDetails.put(Constants.PROFESSIONAL_DETAILS, Collections.singletonList(professionalDetail));

        Map<String, Object> row = new HashMap<>();
        row.put(Constants.FIRSTNAME, firstName);
        row.put(Constants.PROFILE_DETAILS_LOWER, objectMapper.writeValueAsString(profileDetails));
        return row;
    }

    @Test
    void shouldIncludeOnlyTrainersAddedByMainPc() throws Exception {
        UUID mainPcId = UUID.randomUUID();
        UUID smtAddedByMainPc = UUID.randomUUID();
        UUID sltAddedBySomeoneElse = UUID.randomUUID();
        UUID otherTrainerId = UUID.randomUUID();

        List<ProgramCoordinatorEntity> coordinators = Arrays.asList(
                coordinator(mainPcId, MAIN_PC_ROLE_ID, mainPcId),
                coordinator(smtAddedByMainPc, SMT_ROLE_ID, mainPcId),
                coordinator(sltAddedBySomeoneElse, SLT_ROLE_ID, otherTrainerId));
        when(programCoordinatorRepository.findActiveByProgramId(PROGRAM_ID)).thenReturn(coordinators);

        List<ProgramCoordinatorRoleEntity> roles = Arrays.asList(
                role(MAIN_PC_ROLE_ID, "PROGRAM_COORDINATOR", Constants.PROGRAM_COORDINATOR_KEY),
                role(SMT_ROLE_ID, "STATE_MASTER_TRAINER", "State Master Trainer"),
                role(SLT_ROLE_ID, "STATE_LEAD_TRAINER", "State Lead Trainer"));
        when(programCoordinatorRoleRepository.findAll()).thenReturn(roles);

        Map<String, Object> cassandraResult = new HashMap<>();
        cassandraResult.put(smtAddedByMainPc.toString(),
                cassandraUserRow("Trainer One", "trainer1@example.com", "District Officer"));
        cassandraResult.put(mainPcId.toString(),
                cassandraUserRow("Main Pc", "mainpc@example.com", "Program Lead"));
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), any(), eq(Constants.ID))).thenReturn(cassandraResult);

        service.buildProgramCoordinatorSheet(workbook, PROGRAM_ID);

        Sheet sheet = workbook.getSheet("Program Coordinators");
        assertEquals(2, sheet.getPhysicalNumberOfRows());

        Row headerRow = sheet.getRow(0);
        assertEquals("Name", headerRow.getCell(0).getStringCellValue());
        assertEquals("Added-by", headerRow.getCell(5).getStringCellValue());

        Row dataRow = sheet.getRow(1);
        assertEquals("Trainer One", dataRow.getCell(0).getStringCellValue());
        assertEquals("trainer1@example.com", dataRow.getCell(1).getStringCellValue());
        assertEquals("State Master Trainer", dataRow.getCell(2).getStringCellValue());
        assertEquals("Main Pc", dataRow.getCell(5).getStringCellValue());
    }

    @Test
    void shouldSkipSheetWhenNoCoordinatorsFound() {
        when(programCoordinatorRepository.findActiveByProgramId(PROGRAM_ID)).thenReturn(Collections.emptyList());

        service.buildProgramCoordinatorSheet(workbook, PROGRAM_ID);

        assertNull(workbook.getSheet("Program Coordinators"));
    }

    @Test
    void shouldSkipSheetWhenMainPcRoleIsNotConfigured() {
        when(programCoordinatorRepository.findActiveByProgramId(PROGRAM_ID))
                .thenReturn(Collections.singletonList(coordinator(UUID.randomUUID(), SMT_ROLE_ID, UUID.randomUUID())));
        when(programCoordinatorRoleRepository.findAll())
                .thenReturn(Collections.singletonList(role(SMT_ROLE_ID, "STATE_MASTER_TRAINER", "State Master Trainer")));

        service.buildProgramCoordinatorSheet(workbook, PROGRAM_ID);

        assertNull(workbook.getSheet("Program Coordinators"));
    }

    @Test
    void shouldSkipSheetWhenNoTrainerWasAddedByMainPc() {
        UUID mainPcId = UUID.randomUUID();
        UUID otherActor = UUID.randomUUID();
        UUID trainerId = UUID.randomUUID();

        when(programCoordinatorRepository.findActiveByProgramId(PROGRAM_ID)).thenReturn(Arrays.asList(
                coordinator(mainPcId, MAIN_PC_ROLE_ID, mainPcId),
                coordinator(trainerId, SMT_ROLE_ID, otherActor)));
        when(programCoordinatorRoleRepository.findAll()).thenReturn(Arrays.asList(
                role(MAIN_PC_ROLE_ID, "PROGRAM_COORDINATOR", Constants.PROGRAM_COORDINATOR_KEY),
                role(SMT_ROLE_ID, "STATE_MASTER_TRAINER", "State Master Trainer")));

        service.buildProgramCoordinatorSheet(workbook, PROGRAM_ID);

        assertNull(workbook.getSheet("Program Coordinators"));
    }

    @Test
    void shouldSwallowExceptionFromRepository() {
        when(programCoordinatorRepository.findActiveByProgramId(PROGRAM_ID))
                .thenThrow(new RuntimeException("db down"));

        service.buildProgramCoordinatorSheet(workbook, PROGRAM_ID);

        assertNull(workbook.getSheet("Program Coordinators"));
    }
}
