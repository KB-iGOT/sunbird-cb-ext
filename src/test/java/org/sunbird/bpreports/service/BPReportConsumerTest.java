package org.sunbird.bpreports.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.search.SearchHits;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.sunbird.bpreports.postgres.entity.WfStatusEntity;
import org.sunbird.bpreports.postgres.repository.WfStatusEntityRepository;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.storage.service.StorageService;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class BPReportConsumerTest {

    @Mock private WfStatusEntityRepository wfStatusEntityRepository;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private IndexerService indexerService;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private StorageService storageService;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private BPReportsServiceV2 bpReportsServiceV2;

    private final ObjectMapper mapper = new ObjectMapper();

    private BPReportConsumer consumer;

    private final List<File> createdDirsToClean = new ArrayList<>();

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        consumer = new BPReportConsumer(mapper, wfStatusEntityRepository, cassandraOperation, indexerService,
                serverProperties, storageService, outboundRequestHandlerService, bpReportsServiceV2);

        when(serverProperties.getBpReportConsumptionSheetName()).thenReturn("BPReport");
        when(serverProperties.getBpEnrolmentReportContainerName()).thenReturn("bp-container");
        when(serverProperties.getCloudContainerName()).thenReturn("cloud-container");
        when(serverProperties.getUserFormDataIndexV2()).thenReturn("user-form-data-index");
        when(serverProperties.getEsFormIndexType()).thenReturn("form");
        when(serverProperties.getBpEnrolmentReportDefaultFields())
                .thenReturn("{\"" + Constants.FIRSTNAME + "\":\"First Name\"}");

        // Default: empty ES hits so getUserBatchFormData loop exits immediately.
        SearchHits emptyHits = mock(SearchHits.class);
        when(emptyHits.getHits()).thenReturn(new org.elasticsearch.search.SearchHit[0]);
        SearchResponse emptyResponse = mock(SearchResponse.class);
        when(emptyResponse.getHits()).thenReturn(emptyHits);
        try {
            when(indexerService.getEsResult(any(), any(), any(), any())).thenReturn(emptyResponse);
        } catch (Exception e) {
            // unreachable - stubbing only
        }
    }

    @AfterEach
    void cleanup() {
        for (File dir : createdDirsToClean) {
            deleteRecursively(dir);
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

    private WfStatusEntity entity(String userId, String status) {
        WfStatusEntity e = new WfStatusEntity();
        e.setUserId(userId);
        e.setCurrentStatus(status);
        return e;
    }

    // ---------- getAllWfStatusEntitiesByBatchId ----------

    @Test
    void getAllWfStatusEntitiesByBatchId_paginatesThroughAllPages() {
        WfStatusEntity e1 = entity("user1", Constants.APPROVED_UPPER_CASE);
        WfStatusEntity e2 = entity("user2", Constants.REJECTED_UPPER_CASE);
        Page<WfStatusEntity> page1 = new PageImpl<>(Collections.singletonList(e1), PageRequest.of(0, 100), 150);
        Page<WfStatusEntity> page2 = new PageImpl<>(Collections.singletonList(e2), PageRequest.of(1, 100), 150);
        when(wfStatusEntityRepository.findByApplicationId(anyString(), any(Pageable.class)))
                .thenReturn(page1, page2);

        List<WfStatusEntity> result = consumer.getAllWfStatusEntitiesByBatchId("batch1");

        assertEquals(2, result.size());
    }

    // ---------- generateBPReport ----------

    @Test
    void generateBPReport_emptyBatchDetailsUpdatesFailedStatus() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(new HashMap<>()));

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.FAILED_UPPERCASE), anyMap());
    }

    @Test
    void generateBPReport_blankBatchAttributesUpdatesFailedStatus() throws Exception {
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList("org1"));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, "");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));
        when(wfStatusEntityRepository.findByApplicationId(anyString(), any(Pageable.class)))
                .thenReturn(new PageImpl<>(Collections.emptyList(), PageRequest.of(0, 100), 0));

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.FAILED_UPPERCASE), anyMap());
    }

    @Test
    void generateBPReport_happyPath_mdoAdminGeneratesAndUploadsReport() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        WfStatusEntity withdrawn = entity("userW", Constants.WITHDRAWN);
        WfStatusEntity blankUser = entity("", Constants.APPROVED_UPPER_CASE);
        WfStatusEntity approvedUser = entity("user1", Constants.APPROVED_UPPER_CASE);
        WfStatusEntity rejectedUser = entity("user2", Constants.REJECTED_UPPER_CASE);
        WfStatusEntity pendingOtherOrgUser = entity("user3", Constants.SEND_FOR_MDO_APPROVAL);
        Page<WfStatusEntity> page = new PageImpl<>(
                java.util.Arrays.asList(withdrawn, blankUser, approvedUser, rejectedUser, pendingOtherOrgUser),
                PageRequest.of(0, 100), 5);
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class))).thenReturn(page);

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFILE_GROUP_STATUS, Constants.VERIFIED);
        profileDetails.put(Constants.PROFILE_DESIGNATION_STATUS, Constants.VERIFIED);
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, "user1@example.com");
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);
        List<Map<String, Object>> professionalDetails = new ArrayList<>();
        Map<String, Object> professionalDetailsObj = new HashMap<>();
        professionalDetailsObj.put(Constants.GROUP, "Group1");
        professionalDetailsObj.put(Constants.DESIGNATION, "Designation1");
        professionalDetails.add(professionalDetailsObj);
        profileDetails.put(Constants.PROFESSIONAL_DETAILS, professionalDetails);
        Map<String, Object> employmentDetails = new HashMap<>();
        employmentDetails.put(Constants.DEPARTMENTNAME, "Dept1");
        profileDetails.put(Constants.EMPLOYMENT_DETAILS, employmentDetails);
        profileDetails.put(Constants.CADRE_DETAILS, new HashMap<>());

        Map<String, Object> user1Details = new HashMap<>();
        user1Details.put(Constants.FIRSTNAME, "User One");
        user1Details.put(Constants.ROOT_ORG_ID, orgId);
        user1Details.put(Constants.PROFILE_DETAILS_LOWER, mapper.writeValueAsString(profileDetails));
        Map<String, Object> user1Wrapper = new HashMap<>();
        user1Wrapper.put("user1", user1Details);

        Map<String, Object> user2Details = new HashMap<>();
        user2Details.put(Constants.FIRSTNAME, "User Two");
        user2Details.put(Constants.ROOT_ORG_ID, orgId);
        Map<String, Object> user2Wrapper = new HashMap<>();
        user2Wrapper.put("user2", user2Details);

        Map<String, Object> user3Details = new HashMap<>();
        user3Details.put(Constants.FIRSTNAME, "User Three");
        user3Details.put(Constants.ROOT_ORG_ID, "someOtherOrg");
        Map<String, Object> user3Wrapper = new HashMap<>();
        user3Wrapper.put("user3", user3Details);

        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                argThatPropertyMapIdIs("user1"), any(), eq(Constants.ID))).thenReturn(user1Wrapper);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                argThatPropertyMapIdIs("user2"), any(), eq(Constants.ID))).thenReturn(user2Wrapper);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                argThatPropertyMapIdIs("user3"), any(), eq(Constants.ID))).thenReturn(user3Wrapper);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_withSurveyAndCadreDetails_coversFormQuestionsAndCadreBranches() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";
        String surveyId = "survey-" + System.nanoTime();

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        WfStatusEntity approvedUser = entity("user1", Constants.APPROVED_UPPER_CASE);
        Page<WfStatusEntity> page = new PageImpl<>(Collections.singletonList(approvedUser), PageRequest.of(0, 100), 1);
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class))).thenReturn(page);

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFILE_GROUP_STATUS, "NOT_VERIFIED");
        profileDetails.put(Constants.PROFILE_DESIGNATION_STATUS, "NOT_VERIFIED");
        Map<String, Object> employmentDetails = new HashMap<>();
        employmentDetails.put(Constants.EMPLOYEE_CODE, "EMP1");
        employmentDetails.put(Constants.PINCODE, "560001");
        profileDetails.put(Constants.EMPLOYMENT_DETAILS, employmentDetails);
        Map<String, Object> additionalProperties = new HashMap<>();
        additionalProperties.put(Constants.EXTERNAL_SYSTEM_ID, "EXT1");
        profileDetails.put(Constants.ADDITIONAL_PROPERTIES, additionalProperties);
        Map<String, Object> cadreDetails = new HashMap<>();
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE, "TypeA");
        cadreDetails.put(Constants.CIVIL_SERVICE_NAME, "NameA");
        cadreDetails.put(Constants.CADRE_NAME, "CadreA");
        cadreDetails.put(Constants.CADRE_BATCH, "2020");
        cadreDetails.put(Constants.CONTROLLING_AUTHORITY, "AuthorityA");
        profileDetails.put(Constants.CADRE_DETAILS, cadreDetails);

        Map<String, Object> user1Details = new HashMap<>();
        user1Details.put(Constants.FIRSTNAME, "User One");
        user1Details.put(Constants.ROOT_ORG_ID, orgId);
        user1Details.put(Constants.PROFILE_DETAILS_LOWER, mapper.writeValueAsString(profileDetails));
        Map<String, Object> user1Wrapper = new HashMap<>();
        user1Wrapper.put("user1", user1Details);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), any(), eq(Constants.ID))).thenReturn(user1Wrapper);

        Map<String, Object> formField = new HashMap<>();
        formField.put(Constants.CONTEXT_TYPE, Constants.QUESTION);
        formField.put(Constants.NAME, "q1");
        Map<String, Object> formResponseInner = new HashMap<>();
        formResponseInner.put(Constants.FIELDS, Collections.singletonList(formField));
        Map<String, Object> formResult = new HashMap<>();
        formResult.put(Constants.RESPONSE, formResponseInner);
        Map<String, Object> formReadResponse = new HashMap<>();
        formReadResponse.put(Constants.RESULT, formResult);
        when(outboundRequestHandlerService.fetchResultUsingGet(anyString(), anyMap())).thenReturn(formReadResponse);

        Map<String, Object> qa = new HashMap<>();
        qa.put(Constants.QUESTION, "q1");
        qa.put(Constants.ANSWER, "a1");
        Map<String, Object> hitSource = new HashMap<>();
        hitSource.put(Constants.RESPONSES, Collections.singletonList(qa));
        org.elasticsearch.search.SearchHit userFormHit = mock(org.elasticsearch.search.SearchHit.class);
        when(userFormHit.getSourceAsMap()).thenReturn(hitSource);
        SearchHits userFormHits = mock(SearchHits.class);
        when(userFormHits.getHits()).thenReturn(new org.elasticsearch.search.SearchHit[]{userFormHit});
        SearchResponse userFormSearchResponse = mock(SearchResponse.class);
        when(userFormSearchResponse.getHits()).thenReturn(userFormHits);

        SearchHits emptyHits = mock(SearchHits.class);
        when(emptyHits.getHits()).thenReturn(new org.elasticsearch.search.SearchHit[0]);
        SearchResponse emptyResponse = mock(SearchResponse.class);
        when(emptyResponse.getHits()).thenReturn(emptyHits);

        when(indexerService.getEsResult(any(), any(), any(), any())).thenReturn(emptyResponse, userFormSearchResponse);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        request.put(Constants.SURVEY_ID, surveyId);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_programCoordinatorRequesterUsesMandatoryFieldsMapping() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";

        List<Map<String, Object>> mandatoryFields = new ArrayList<>();
        Map<String, Object> field = new HashMap<>();
        field.put(Constants.FIELD, "profile.firstName");
        field.put(Constants.DISPLAY_NAME, "First Name");
        mandatoryFields.add(field);

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        batchAttributes.put(Constants.BATCH_ENROL_MANDATORY_PROFILE_FIELDS, mandatoryFields);

        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class)))
                .thenReturn(new PageImpl<>(Collections.emptyList(), PageRequest.of(0, 100), 0));

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, "PROGRAM_COORDINATOR");

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_uploadReturnsNullUrlDoesNotUpdateCompleted() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class)))
                .thenReturn(new PageImpl<>(Collections.emptyList(), PageRequest.of(0, 100), 0));

        SBApiResponse uploadResponse = new SBApiResponse(); // no URL set
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_outerExceptionUpdatesFailedStatus() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenThrow(new RuntimeException("cassandra down"));

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.FAILED_UPPERCASE), anyMap());
    }

    @Test
    void generateBPReport_formQuestionsNotFoundWhenFormReadResponseEmpty() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";
        String surveyId = "survey-" + System.nanoTime();

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class)))
                .thenReturn(new PageImpl<>(Collections.emptyList(), PageRequest.of(0, 100), 0));

        // Empty form read response: MapUtils.isEmpty branch in getFormQuestionsList
        when(outboundRequestHandlerService.fetchResultUsingGet(anyString(), anyMap())).thenReturn(new HashMap<>());

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        request.put(Constants.SURVEY_ID, surveyId);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_mandatoryProfileFieldsNullThrowsAndMarksFailed() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";

        // No BATCH_ENROL_MANDATORY_PROFILE_FIELDS key present -> mandatoryProfileFields will be null
        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class)))
                .thenReturn(new PageImpl<>(Collections.emptyList(), PageRequest.of(0, 100), 0));

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, "PROGRAM_COORDINATOR");

        consumer.generateBPReport(request);

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.FAILED_UPPERCASE), anyMap());
    }

    @Test
    void generateBPReport_defaultFieldsEmptyDisplayNameThrowsAndMarksFailed() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";

        when(serverProperties.getBpEnrolmentReportDefaultFields())
                .thenReturn("{\"" + Constants.FIRSTNAME + "\":\"\"}");

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class)))
                .thenReturn(new PageImpl<>(Collections.emptyList(), PageRequest.of(0, 100), 0));

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.FAILED_UPPERCASE), anyMap());
    }

    @Test
    void generateBPReport_coversPcApprovalAndUnknownStatusEnrollmentBranches() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        WfStatusEntity pcPendingUser = entity("user1", Constants.SEND_FOR_PC_APPROVAL);
        WfStatusEntity unknownStatusUser = entity("user2", "SOME_UNKNOWN_STATUS");
        Page<WfStatusEntity> page = new PageImpl<>(
                java.util.Arrays.asList(pcPendingUser, unknownStatusUser), PageRequest.of(0, 100), 2);
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class))).thenReturn(page);

        Map<String, Object> user1Details = new HashMap<>();
        user1Details.put(Constants.FIRSTNAME, "User One");
        user1Details.put(Constants.ROOT_ORG_ID, orgId);
        Map<String, Object> user1Wrapper = new HashMap<>();
        user1Wrapper.put("user1", user1Details);

        Map<String, Object> user2Details = new HashMap<>();
        user2Details.put(Constants.FIRSTNAME, "User Two");
        user2Details.put(Constants.ROOT_ORG_ID, orgId);
        Map<String, Object> user2Wrapper = new HashMap<>();
        user2Wrapper.put("user2", user2Details);

        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                argThatPropertyMapIdIs("user1"), any(), eq(Constants.ID))).thenReturn(user1Wrapper);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                argThatPropertyMapIdIs("user2"), any(), eq(Constants.ID))).thenReturn(user2Wrapper);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_getUserFormDataIOExceptionHandledGracefully() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";
        String surveyId = "survey-" + System.nanoTime();

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        WfStatusEntity approvedUser = entity("user1", Constants.APPROVED_UPPER_CASE);
        Page<WfStatusEntity> page = new PageImpl<>(Collections.singletonList(approvedUser), PageRequest.of(0, 100), 1);
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class))).thenReturn(page);

        Map<String, Object> user1Details = new HashMap<>();
        user1Details.put(Constants.FIRSTNAME, "User One");
        user1Details.put(Constants.ROOT_ORG_ID, orgId);
        Map<String, Object> user1Wrapper = new HashMap<>();
        user1Wrapper.put("user1", user1Details);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), any(), eq(Constants.ID))).thenReturn(user1Wrapper);

        // First ES call (getUserBatchFormData) returns empty response; second call (getUserFormData) throws IOException
        SearchHits emptyHits = mock(SearchHits.class);
        when(emptyHits.getHits()).thenReturn(new org.elasticsearch.search.SearchHit[0]);
        SearchResponse emptyResponse = mock(SearchResponse.class);
        when(emptyResponse.getHits()).thenReturn(emptyHits);
        when(indexerService.getEsResult(any(), any(), any(), any()))
                .thenReturn(emptyResponse)
                .thenThrow(new java.io.IOException("ES down"));

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        request.put(Constants.SURVEY_ID, surveyId);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_userDetailsEmptySkipsUser() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        WfStatusEntity approvedUser = entity("user1", Constants.APPROVED_UPPER_CASE);
        Page<WfStatusEntity> page = new PageImpl<>(Collections.singletonList(approvedUser), PageRequest.of(0, 100), 1);
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class))).thenReturn(page);

        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), any(), eq(Constants.ID))).thenReturn(new HashMap<>());

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_orgMismatchSkipsUser() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String contentOrgId = "content-org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(contentOrgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        WfStatusEntity approvedUser = entity("user1", Constants.APPROVED_UPPER_CASE);
        Page<WfStatusEntity> page = new PageImpl<>(Collections.singletonList(approvedUser), PageRequest.of(0, 100), 1);
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class))).thenReturn(page);

        Map<String, Object> user1Details = new HashMap<>();
        user1Details.put(Constants.FIRSTNAME, "User One");
        user1Details.put(Constants.ROOT_ORG_ID, "some-other-org");
        Map<String, Object> user1Wrapper = new HashMap<>();
        user1Wrapper.put("user1", user1Details);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), any(), eq(Constants.ID))).thenReturn(user1Wrapper);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_innerExceptionForUserIsCaughtAndProcessingContinues() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        WfStatusEntity approvedUser = entity("user1", Constants.APPROVED_UPPER_CASE);
        Page<WfStatusEntity> page = new PageImpl<>(Collections.singletonList(approvedUser), PageRequest.of(0, 100), 1);
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class))).thenReturn(page);

        Map<String, Object> user1Details = new HashMap<>();
        user1Details.put(Constants.FIRSTNAME, "User One");
        user1Details.put(Constants.ROOT_ORG_ID, orgId);
        user1Details.put(Constants.PROFILE_DETAILS_LOWER, "not-valid-json");
        Map<String, Object> user1Wrapper = new HashMap<>();
        user1Wrapper.put("user1", user1Details);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), any(), eq(Constants.ID))).thenReturn(user1Wrapper);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_noFormAnswersShowsNotAvailablePlaceholder() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";
        String surveyId = "survey-" + System.nanoTime();

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        WfStatusEntity approvedUser = entity("user1", Constants.APPROVED_UPPER_CASE);
        Page<WfStatusEntity> page = new PageImpl<>(Collections.singletonList(approvedUser), PageRequest.of(0, 100), 1);
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class))).thenReturn(page);

        Map<String, Object> user1Details = new HashMap<>();
        user1Details.put(Constants.FIRSTNAME, "User One");
        user1Details.put(Constants.ROOT_ORG_ID, orgId);
        Map<String, Object> user1Wrapper = new HashMap<>();
        user1Wrapper.put("user1", user1Details);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), any(), eq(Constants.ID))).thenReturn(user1Wrapper);

        Map<String, Object> formField = new HashMap<>();
        formField.put(Constants.CONTEXT_TYPE, Constants.QUESTION);
        formField.put(Constants.NAME, "q1");
        Map<String, Object> formResponseInner = new HashMap<>();
        formResponseInner.put(Constants.FIELDS, Collections.singletonList(formField));
        Map<String, Object> formResult = new HashMap<>();
        formResult.put(Constants.RESPONSE, formResponseInner);
        Map<String, Object> formReadResponse = new HashMap<>();
        formReadResponse.put(Constants.RESULT, formResult);
        when(outboundRequestHandlerService.fetchResultUsingGet(anyString(), anyMap())).thenReturn(formReadResponse);

        // indexerService keeps returning the default empty response configured in setUp,
        // so no form answers are found for this user and the "No Questions/Ans Available" branch is hit.

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        request.put(Constants.SURVEY_ID, surveyId);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_userBatchFormDataPaginatesAcrossMultiplePages() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        WfStatusEntity approvedUser = entity("user1", Constants.APPROVED_UPPER_CASE);
        Page<WfStatusEntity> page = new PageImpl<>(Collections.singletonList(approvedUser), PageRequest.of(0, 100), 1);
        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class))).thenReturn(page);

        Map<String, Object> user1Details = new HashMap<>();
        user1Details.put(Constants.FIRSTNAME, "User One");
        user1Details.put(Constants.ROOT_ORG_ID, orgId);
        Map<String, Object> user1Wrapper = new HashMap<>();
        user1Wrapper.put("user1", user1Details);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
                anyMap(), any(), eq(Constants.ID))).thenReturn(user1Wrapper);

        Map<String, Object> qa = new HashMap<>();
        qa.put(Constants.QUESTION, "q1");
        qa.put(Constants.ANSWER, "a1");
        Map<String, Object> batchFormSource = new HashMap<>();
        batchFormSource.put(Constants.RESPONSES, Collections.singletonList(qa));
        batchFormSource.put(Constants.SUBMITTED_BY, "user1");
        org.elasticsearch.search.SearchHit batchFormHit = mock(org.elasticsearch.search.SearchHit.class);
        when(batchFormHit.getSourceAsMap()).thenReturn(batchFormSource);
        when(batchFormHit.getSortValues()).thenReturn(new Object[]{"sort-1"});
        SearchHits firstPageHits = mock(SearchHits.class);
        when(firstPageHits.getHits()).thenReturn(new org.elasticsearch.search.SearchHit[]{batchFormHit});
        SearchResponse firstPageResponse = mock(SearchResponse.class);
        when(firstPageResponse.getHits()).thenReturn(firstPageHits);

        SearchHits emptyHits = mock(SearchHits.class);
        when(emptyHits.getHits()).thenReturn(new org.elasticsearch.search.SearchHit[0]);
        SearchResponse emptyResponse = mock(SearchResponse.class);
        when(emptyResponse.getHits()).thenReturn(emptyHits);

        // No SURVEY_ID in request, so only getUserBatchFormData calls indexerService:
        // first page (non-empty, triggers another iteration) then an empty page that breaks the loop.
        when(indexerService.getEsResult(any(), any(), any(), any())).thenReturn(firstPageResponse, emptyResponse);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(indexerService, org.mockito.Mockito.times(2)).getEsResult(any(), any(), any(), any());
        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void generateBPReport_userBatchFormDataIOExceptionHandledGracefully() throws Exception {
        String orgId = "org-" + System.nanoTime();
        String courseId = "course-" + System.nanoTime();
        String batchId = "batch1";

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class)))
                .thenReturn(new PageImpl<>(Collections.emptyList(), PageRequest.of(0, 100), 0));

        when(indexerService.getEsResult(any(), any(), any(), any())).thenThrow(new java.io.IOException("ES down"));

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    @Test
    void uploadBPReportAndUpdateDatabase_reusesExistingDirectory() throws Exception {
        String orgId = "org-fixed-" + System.nanoTime();
        String courseId = "course-fixed";
        String batchId = "batch1";

        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put(Constants.PROFILE_SURVEY_ID, "profileSurvey1");
        Map<String, Object> batchReadResp = new HashMap<>();
        batchReadResp.put(Constants.CREATED_FOR, Collections.singletonList(orgId));
        batchReadResp.put(Constants.BATCH_ATTRIBUTES, mapper.writeValueAsString(batchAttributes));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchReadResp));

        when(wfStatusEntityRepository.findByApplicationId(eq(batchId), any(Pageable.class)))
                .thenReturn(new PageImpl<>(Collections.emptyList(), PageRequest.of(0, 100), 0));

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cloud/bp-report.xlsx");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, courseId);
        request.put(Constants.BATCH_ID, batchId);
        request.put(Constants.ORG_ID, orgId);
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        // Run twice with identical path so the second run exercises the
        // "directory already exists" branch in uploadBPReportAndUpdateDatabase.
        consumer.generateBPReport(request);
        consumer.generateBPReport(request);

        createdDirsToClean.add(new File(Constants.LOCAL_BASE_PATH + "bpreports" + "/" + orgId));

        verify(cassandraOperation, org.mockito.Mockito.times(2)).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE), argThatStatusIs(Constants.COMPLETED_UPPER_CASE), anyMap());
    }

    // ---------- initiateBPReportGeneration ----------

    @Test
    void initiateBPReportGeneration_invalidJsonIsCaughtGracefully() {
        consumer.initiateBPReportGeneration("not-valid-json");
        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void initiateBPReportGeneration_missingRequiredFieldsSkipsProcessing() throws Exception {
        Map<String, Object> request = new HashMap<>();
        consumer.initiateBPReportGeneration(mapper.writeValueAsString(request));
        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void initiateBPReportGeneration_unknownVersionSkipsProcessing() throws Exception {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        request.put(Constants.BP_REPORT_VERSION, "v3");

        consumer.initiateBPReportGeneration(mapper.writeValueAsString(request));

        verifyNoInteractions(cassandraOperation);
        verifyNoInteractions(bpReportsServiceV2);
    }

    @Test
    void initiateBPReportGeneration_v1DelegatesToGenerateBPReport() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(new HashMap<>()));

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        request.put(Constants.BP_REPORT_VERSION, Constants.BP_REPORT_VERSION_V1);

        consumer.initiateBPReportGeneration(mapper.writeValueAsString(request));

        verify(cassandraOperation).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.BP_ENROLMENT_REPORT_TABLE),
                argThatStatusIs(Constants.FAILED_UPPERCASE), anyMap());
    }

    @Test
    void initiateBPReportGeneration_v2DelegatesToBPReportsServiceV2() throws Exception {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);
        request.put(Constants.BP_REPORT_VERSION, Constants.BP_REPORT_VERSION_V2);

        consumer.initiateBPReportGeneration(mapper.writeValueAsString(request));

        verify(bpReportsServiceV2).processBPReportV2(any());
        verifyNoInteractions(cassandraOperation);
    }

    // ---------- processBPReportGenerationMessage (private, invoked via reflection) ----------

    @Test
    void processBPReportGenerationMessage_blankValueLogsErrorSynchronously() throws Exception {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic", 0, 0, "key", "");
        invokeProcessMessage(consumerRecord);
        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void processBPReportGenerationMessage_nonBlankValueProcessesAsynchronously() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(new HashMap<>()));

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.ORG_ID, "org1");
        request.put(Constants.REPORT_REQUESTER, Constants.MDO_ADMIN);

        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic", 0, 0, "key", mapper.writeValueAsString(request));
        invokeProcessMessage(consumerRecord);

        verify(cassandraOperation, timeout(3000)).updateRecord(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
                eq(Constants.BP_ENROLMENT_REPORT_TABLE), argThatStatusIs(Constants.FAILED_UPPERCASE), anyMap());
    }

    private void invokeProcessMessage(ConsumerRecord<String, String> consumerRecord) throws Exception {
        java.lang.reflect.Method method = BPReportConsumer.class.getDeclaredMethod("processBPReportGenerationMessage", ConsumerRecord.class);
        method.setAccessible(true);
        method.invoke(consumer, consumerRecord);
    }

    // ---------- helper matchers ----------

    private Map<String, Object> argThatStatusIs(String status) {
        return org.mockito.ArgumentMatchers.argThat(map -> map != null && status.equals(map.get(Constants.STATUS)));
    }

    private Map<String, Object> argThatPropertyMapIdIs(String id) {
        return org.mockito.ArgumentMatchers.argThat(map -> map != null && id.equals(map.get(Constants.ID)));
    }

    private static <T> T eq(T value) {
        return org.mockito.ArgumentMatchers.eq(value);
    }
}
