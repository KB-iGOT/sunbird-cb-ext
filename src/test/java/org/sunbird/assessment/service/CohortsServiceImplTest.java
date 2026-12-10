package org.sunbird.assessment.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.assessment.repo.CohortUsers;
import org.sunbird.assessment.repo.UserAssessmentTopPerformerRepository;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.OpenSaberApiPersonalDetail;
import org.sunbird.common.model.OpenSaberApiUserProfile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SearchUserApiContent;
import org.sunbird.common.model.SunbirdApiHierarchyResultContent;
import org.sunbird.common.model.SunbirdApiRespParam;
import org.sunbird.common.model.SunbirdApiRespResult;
import org.sunbird.common.model.SunbirdApiResp;
import org.sunbird.common.model.SunbirdUserProfessionalDetail;
import org.sunbird.common.model.SunbirdUserProfileDetail;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.user.service.UserUtilityService;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class CohortsServiceImplTest {

    @Mock private UserUtilityService userUtilService;
    @Mock private ContentService contentService;
    @Mock private UserAssessmentTopPerformerRepository userAssessmentTopPerformerRepo;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private CbExtServerProperties cbExtServerProperties;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private IndexerService indexerService;

    private CohortsServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new CohortsServiceImpl(
                userUtilService, contentService, userAssessmentTopPerformerRepo,
                outboundRequestHandlerService, cbExtServerProperties, cassandraOperation, indexerService);

        // default: content under test is never the Comprehensive Assessment category unless a
        // test overrides this to exercise the autoEnrollComprehensiveAssessmentViaCourseService path.
        when(cbExtServerProperties.getComprehensiveAssessmentCategory()).thenReturn("Comprehensive Assessment");
    }


    // ---------- getTopPerformers ----------

    private OpenSaberApiUserProfile buildUserProfile(String email, String firstName) {
        OpenSaberApiUserProfile profile = new OpenSaberApiUserProfile();
        OpenSaberApiPersonalDetail personalDetail = new OpenSaberApiPersonalDetail();
        personalDetail.setPrimaryEmail(email);
        personalDetail.setFirstname(firstName);
        profile.setPersonalDetails(personalDetail);
        return profile;
    }

    @Test
    void getTopPerformers_success() {
        when(contentService.getHeirarchyResponse(anyString())).thenReturn(null);

        List<Map<String, Object>> topLearnerRecords = new ArrayList<>();
        Map<String, Object> row1 = new HashMap<>();
        row1.put("user_id", "user1");
        topLearnerRecords.add(row1);
        Map<String, Object> row2 = new HashMap<>();
        row2.put("user_id", "user2");
        topLearnerRecords.add(row2);
        when(userAssessmentTopPerformerRepo.findByPrimaryKeyRootOrgAndPrimaryKeyParentSourceIdIn(anyString(), anyList()))
                .thenReturn(topLearnerRecords);

        Map<String, Object> learnerMap = new HashMap<>();
        learnerMap.put("user1", buildUserProfile("user1@test.com", "User1"));
        learnerMap.put("user2", buildUserProfile("user2@test.com", "User2"));
        when(userUtilService.getUsersDataFromUserIds(anyString(), anyList(), anyList())).thenReturn(learnerMap);

        List<CohortUsers> result = service.getTopPerformers("rootOrg1", "content1", "user2", 5);

        assertEquals(1, result.size());
        assertEquals("user1@test.com", result.get(0).getEmail());
    }

    @Test
    void getTopPerformers_countLimitRespected() {
        when(contentService.getHeirarchyResponse(anyString())).thenReturn(null);

        List<Map<String, Object>> topLearnerRecords = new ArrayList<>();
        Map<String, Object> row1 = new HashMap<>();
        row1.put("user_id", "user1");
        topLearnerRecords.add(row1);
        Map<String, Object> row2 = new HashMap<>();
        row2.put("user_id", "user2");
        topLearnerRecords.add(row2);
        when(userAssessmentTopPerformerRepo.findByPrimaryKeyRootOrgAndPrimaryKeyParentSourceIdIn(anyString(), anyList()))
                .thenReturn(topLearnerRecords);

        Map<String, Object> learnerMap = new HashMap<>();
        learnerMap.put("user1", buildUserProfile("user1@test.com", "User1"));
        learnerMap.put("user2", buildUserProfile("user2@test.com", "User2"));
        when(userUtilService.getUsersDataFromUserIds(anyString(), anyList(), anyList())).thenReturn(learnerMap);

        List<CohortUsers> result = service.getTopPerformers("rootOrg1", "content1", "noone", 1);

        assertEquals(1, result.size());
    }

    @Test
    void getTopPerformers_noTopLearnersReturnsEmptyList() {
        when(contentService.getHeirarchyResponse(anyString())).thenReturn(null);
        when(userAssessmentTopPerformerRepo.findByPrimaryKeyRootOrgAndPrimaryKeyParentSourceIdIn(anyString(), anyList()))
                .thenReturn(new ArrayList<>());

        List<CohortUsers> result = service.getTopPerformers("rootOrg1", "content1", "user1", 5);

        assertTrue(result.isEmpty());
    }

    @Test
    void getTopPerformers_hierarchyWithChildrenExpandsAssessmentIdList() {
        SunbirdApiResp hierarchyResponse = new SunbirdApiResp();
        SunbirdApiRespParam params = new SunbirdApiRespParam();
        params.setStatus("successful");
        hierarchyResponse.setParams(params);
        SunbirdApiRespResult resultWrapper = new SunbirdApiRespResult();
        SunbirdApiHierarchyResultContent content = new SunbirdApiHierarchyResultContent();
        SunbirdApiHierarchyResultContent child = new SunbirdApiHierarchyResultContent();
        child.setIdentifier("child1");
        content.setChildren(Arrays.asList(child));
        resultWrapper.setContent(content);
        hierarchyResponse.setResult(resultWrapper);
        when(contentService.getHeirarchyResponse(anyString())).thenReturn(hierarchyResponse);
        when(userAssessmentTopPerformerRepo.findByPrimaryKeyRootOrgAndPrimaryKeyParentSourceIdIn(anyString(), anyList()))
                .thenReturn(new ArrayList<>());

        List<CohortUsers> result = service.getTopPerformers("rootOrg1", "content1", "user1", 5);

        assertTrue(result.isEmpty());
    }

    @Test
    void getTopPerformers_hierarchyExceptionIsHandled() {
        when(contentService.getHeirarchyResponse(anyString())).thenThrow(new RuntimeException("boom"));
        when(userAssessmentTopPerformerRepo.findByPrimaryKeyRootOrgAndPrimaryKeyParentSourceIdIn(anyString(), anyList()))
                .thenReturn(new ArrayList<>());

        List<CohortUsers> result = service.getTopPerformers("rootOrg1", "content1", "user1", 5);

        assertTrue(result.isEmpty());
    }

    @Test
    void getTopPerformers_hierarchyStatusNotSuccessfulLogsWarning() {
        SunbirdApiResp hierarchyResponse = new SunbirdApiResp();
        SunbirdApiRespParam params = new SunbirdApiRespParam();
        params.setStatus("failed");
        hierarchyResponse.setParams(params);
        when(contentService.getHeirarchyResponse(anyString())).thenReturn(hierarchyResponse);
        when(userAssessmentTopPerformerRepo.findByPrimaryKeyRootOrgAndPrimaryKeyParentSourceIdIn(anyString(), anyList()))
                .thenReturn(new ArrayList<>());

        List<CohortUsers> result = service.getTopPerformers("rootOrg1", "content1", "user1", 5);

        assertTrue(result.isEmpty());
    }

    @Test
    void getTopPerformers_hierarchyNoChildrenButHasParentRecursesToParent() {
        SunbirdApiResp childResponse = new SunbirdApiResp();
        SunbirdApiRespParam childParams = new SunbirdApiRespParam();
        childParams.setStatus("successful");
        childResponse.setParams(childParams);
        SunbirdApiRespResult childResultWrapper = new SunbirdApiRespResult();
        SunbirdApiHierarchyResultContent childContent = new SunbirdApiHierarchyResultContent();
        childContent.setParent("parent1");
        childResultWrapper.setContent(childContent);
        childResponse.setResult(childResultWrapper);

        when(contentService.getHeirarchyResponse("content1")).thenReturn(childResponse);
        when(contentService.getHeirarchyResponse("parent1")).thenReturn(null);
        when(userAssessmentTopPerformerRepo.findByPrimaryKeyRootOrgAndPrimaryKeyParentSourceIdIn(anyString(), anyList()))
                .thenReturn(new ArrayList<>());

        List<CohortUsers> result = service.getTopPerformers("rootOrg1", "content1", "user1", 5);

        assertTrue(result.isEmpty());
    }

    // ---------- getActiveUsers ----------

    @Test
    void getActiveUsers_contentSearchFailsReturnsEmptyList() throws Exception {
        when(contentService.searchLiveContent(anyString(), anyString())).thenReturn(null);

        List<CohortUsers> result = service.getActiveUsers("xAuth", "rootOrgId1", "rootOrg1", "content1", "user1", 5, true);

        assertTrue(result.isEmpty());
    }

    @Test
    void getActiveUsers_success() throws Exception {
        Map<String, Object> batch = new HashMap<>();
        batch.put("batchId", "batch1");
        batch.put("status", 1);
        List<Map<String, Object>> batchesList = new ArrayList<>();
        batchesList.add(batch);
        Map<String, Object> contentResult = new HashMap<>();
        contentResult.put(Constants.CONTENT, Arrays.asList(buildContentWithBatches(batchesList)));
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.RESULT, contentResult);
        when(contentService.searchLiveContent(anyString(), anyString())).thenReturn(contentResponse);

        List<String> participantList = new ArrayList<>(Arrays.asList("user1", "user2"));
        when(contentService.getParticipantsList(anyString(), anyList())).thenReturn(participantList);

        SearchUserApiContent userContent = new SearchUserApiContent();
        userContent.setUserId("user1");
        userContent.setEmail("user1@test.com");
        userContent.setFirstName("User1");
        userContent.setChannel("ChannelX");
        SunbirdUserProfileDetail profileDetail = new SunbirdUserProfileDetail();
        SunbirdUserProfessionalDetail profDetail = new SunbirdUserProfessionalDetail();
        profDetail.setDesignation("Engineer");
        profileDetail.setProfessionalDetails(Arrays.asList(profDetail));
        userContent.setProfileDetails(profileDetail);

        Map<String, Object> participantMap = new HashMap<>();
        participantMap.put("user1", userContent);
        when(userUtilService.getUsersDataFromUserIds(anyString(), anyList(), anyList())).thenReturn(participantMap);

        List<CohortUsers> result = service.getActiveUsers("xAuth", "rootOrgId1", "rootOrg1", "content1", "user1", 5, true);

        assertEquals(1, result.size());
        assertEquals("Engineer", result.get(0).getDepartment());
    }

    @Test
    void getActiveUsers_participantCountLimitApplied() throws Exception {
        Map<String, Object> batch = new HashMap<>();
        batch.put("batchId", "batch1");
        batch.put("status", 1);
        List<Map<String, Object>> batchesList = new ArrayList<>();
        batchesList.add(batch);
        Map<String, Object> contentResult = new HashMap<>();
        contentResult.put(Constants.CONTENT, Arrays.asList(buildContentWithBatches(batchesList)));
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.RESULT, contentResult);
        when(contentService.searchLiveContent(anyString(), anyString())).thenReturn(contentResponse);

        List<String> participantList = new ArrayList<>(Arrays.asList("user1", "user2", "user3"));
        when(contentService.getParticipantsList(anyString(), anyList())).thenReturn(participantList);

        SearchUserApiContent u1 = new SearchUserApiContent();
        u1.setUserId("user1");
        u1.setEmail("user1@test.com");
        u1.setFirstName("User1");
        SearchUserApiContent u2 = new SearchUserApiContent();
        u2.setUserId("user2");
        u2.setEmail("user2@test.com");
        u2.setFirstName("User2");
        Map<String, Object> participantMap = new HashMap<>();
        participantMap.put("user1", u1);
        participantMap.put("user2", u2);
        when(userUtilService.getUsersDataFromUserIds(anyString(), anyList(), anyList())).thenReturn(participantMap);

        List<CohortUsers> result = service.getActiveUsers("xAuth", "rootOrgId1", "rootOrg1", "content1", "user1", 1, true);

        assertEquals(1, result.size());
    }

    @Test
    void getActiveUsers_emptyParticipantListReturnsEmpty() throws Exception {
        Map<String, Object> batch = new HashMap<>();
        batch.put("batchId", "batch1");
        batch.put("status", 1);
        List<Map<String, Object>> batchesList = new ArrayList<>();
        batchesList.add(batch);
        Map<String, Object> contentResult = new HashMap<>();
        contentResult.put(Constants.CONTENT, Arrays.asList(buildContentWithBatches(batchesList)));
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.RESULT, contentResult);
        when(contentService.searchLiveContent(anyString(), anyString())).thenReturn(contentResponse);
        when(contentService.getParticipantsList(anyString(), anyList())).thenReturn(new ArrayList<>());

        List<CohortUsers> result = service.getActiveUsers("xAuth", "rootOrgId1", "rootOrg1", "content1", "user1", 5, true);

        assertTrue(result.isEmpty());
    }

    private Map<String, Object> buildContentWithBatches(List<Map<String, Object>> batchesList) {
        Map<String, Object> contentItem = new HashMap<>();
        contentItem.put(Constants.BATCHES, batchesList);
        return contentItem;
    }

    // ---------- autoEnrollmentInCourseV2 ----------

    private Map<String, Object> buildAutoEnrollContentResponse(String primaryCategory, List<Map<String, Object>> batches) {
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.PRIMARY_CATEGORY, primaryCategory);
        contentResponse.put(Constants.BATCHES, batches);
        return contentResponse;
    }

    private Map<String, Object> buildBatchMap(String batchId, int status, boolean isActive) {
        Map<String, Object> batch = new HashMap<>();
        batch.put("batchId", batchId);
        batch.put("status", status);
        Map<String, Object> attrs = new HashMap<>();
        attrs.put("isActiveBatch", isActive);
        batch.put("batchAttributes", attrs);
        return batch;
    }

    @Test
    void autoEnrollmentInCourseV2_contentNotAvailable() throws Exception {
        when(contentService.readContent(anyString())).thenReturn(new HashMap<>());

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void autoEnrollmentInCourseV2_primaryCategoryNotAccepted() throws Exception {
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Collection", new ArrayList<>()));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void autoEnrollmentInCourseV2_noBatchesAvailable() throws Exception {
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", new ArrayList<>()));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void autoEnrollmentInCourseV2_allBatchesClosedReturnsBadRequest() throws Exception {
        List<Map<String, Object>> batches = Arrays.asList(buildBatchMap("batch1", 2, false));
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", batches));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void autoEnrollmentInCourseV2_multipleBatchesNoneActiveReturnsInternalServerError() throws Exception {
        List<Map<String, Object>> batches = Arrays.asList(
                buildBatchMap("batch1", 1, false),
                buildBatchMap("batch2", 1, false));
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", batches));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void autoEnrollmentInCourseV2_alreadyEnrolledInDifferentBatchReturnsBadRequest() throws Exception {
        List<Map<String, Object>> batches = Arrays.asList(buildBatchMap("batch1", 1, true));
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", batches));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));

        List<Map<String, Object>> activeEnrollments = new ArrayList<>();
        Map<String, Object> enrollment = new HashMap<>();
        enrollment.put(Constants.ACTIVE, true);
        enrollment.put(Constants.BATCH_ID, "otherBatch");
        activeEnrollments.add(enrollment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(activeEnrollments);

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void autoEnrollmentInCourseV2_alreadyEnrolledInSameBatchReturnsExistingSuccess() throws Exception {
        List<Map<String, Object>> batches = Arrays.asList(buildBatchMap("batch1", 1, true));
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", batches));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));

        List<Map<String, Object>> activeEnrollments = new ArrayList<>();
        Map<String, Object> enrollment = new HashMap<>();
        enrollment.put(Constants.ACTIVE, true);
        enrollment.put(Constants.BATCH_ID, "batch1");
        activeEnrollments.add(enrollment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(activeEnrollments);

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void autoEnrollmentInCourseV2_successfulEnrollment() throws Exception {
        List<Map<String, Object>> batches = Arrays.asList(buildBatchMap("batch1", 1, true));
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", batches));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        Map<String, Object> enrollResponse = new HashMap<>();
        enrollResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(enrollResponse);

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void autoEnrollmentInCourseV2_enrollmentFailureWithErrMsg() throws Exception {
        List<Map<String, Object>> batches = Arrays.asList(buildBatchMap("batch1", 1, true));
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", batches));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        Map<String, Object> enrollResponse = new HashMap<>();
        enrollResponse.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        Map<String, Object> paramsMap = new HashMap<>();
        paramsMap.put("errmsg", "Batch is full");
        enrollResponse.put(Constants.PARAMS, paramsMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(enrollResponse);

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Batch is full", response.getParams().getErrmsg());
    }

    @Test
    void autoEnrollmentInCourseV2_exceptionReturnsInternalServerError() throws Exception {
        when(contentService.readContent(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- additional branch coverage ----------

    @Test
    void getTopPerformers_comparatorSortsByTsCreatedDescendingWhenBothPresent() {
        when(contentService.getHeirarchyResponse(anyString())).thenReturn(null);

        List<Map<String, Object>> topLearnerRecords = new ArrayList<>();
        Map<String, Object> row1 = new HashMap<>();
        row1.put("user_id", "user1");
        row1.put(CohortsServiceImpl.TS_CREATED, new Date(1000L));
        topLearnerRecords.add(row1);
        Map<String, Object> row2 = new HashMap<>();
        row2.put("user_id", "user2");
        row2.put(CohortsServiceImpl.TS_CREATED, new Date(2000L));
        topLearnerRecords.add(row2);
        when(userAssessmentTopPerformerRepo.findByPrimaryKeyRootOrgAndPrimaryKeyParentSourceIdIn(anyString(), anyList()))
                .thenReturn(topLearnerRecords);

        Map<String, Object> learnerMap = new HashMap<>();
        learnerMap.put("user1", buildUserProfile("user1@test.com", "User1"));
        learnerMap.put("user2", buildUserProfile("user2@test.com", "User2"));
        when(userUtilService.getUsersDataFromUserIds(anyString(), anyList(), anyList())).thenReturn(learnerMap);

        List<CohortUsers> result = service.getTopPerformers("rootOrg1", "content1", "noone", 5);

        assertEquals(2, result.size());
        assertEquals("user2@test.com", result.get(0).getEmail());
        assertEquals("user1@test.com", result.get(1).getEmail());
    }

    @Test
    void getTopPerformers_userIdMissingFromEmailMapIsSkipped() {
        when(contentService.getHeirarchyResponse(anyString())).thenReturn(null);

        List<Map<String, Object>> topLearnerRecords = new ArrayList<>();
        Map<String, Object> row1 = new HashMap<>();
        row1.put("user_id", "user1");
        topLearnerRecords.add(row1);
        Map<String, Object> row2 = new HashMap<>();
        row2.put("user_id", "user2");
        topLearnerRecords.add(row2);
        when(userAssessmentTopPerformerRepo.findByPrimaryKeyRootOrgAndPrimaryKeyParentSourceIdIn(anyString(), anyList()))
                .thenReturn(topLearnerRecords);

        Map<String, Object> learnerMap = new HashMap<>();
        learnerMap.put("user1", buildUserProfile("user1@test.com", "User1"));
        when(userUtilService.getUsersDataFromUserIds(anyString(), anyList(), anyList())).thenReturn(learnerMap);

        List<CohortUsers> result = service.getTopPerformers("rootOrg1", "content1", "noone", 5);

        assertEquals(1, result.size());
        assertEquals("user1@test.com", result.get(0).getEmail());
    }

    @Test
    void getTopPerformers_duplicateEmailForDifferentUserIdIsSkipped() {
        when(contentService.getHeirarchyResponse(anyString())).thenReturn(null);

        List<Map<String, Object>> topLearnerRecords = new ArrayList<>();
        Map<String, Object> row1 = new HashMap<>();
        row1.put("user_id", "user1");
        topLearnerRecords.add(row1);
        Map<String, Object> row2 = new HashMap<>();
        row2.put("user_id", "user3");
        topLearnerRecords.add(row2);
        when(userAssessmentTopPerformerRepo.findByPrimaryKeyRootOrgAndPrimaryKeyParentSourceIdIn(anyString(), anyList()))
                .thenReturn(topLearnerRecords);

        Map<String, Object> learnerMap = new HashMap<>();
        learnerMap.put("user1", buildUserProfile("dup@test.com", "User1"));
        learnerMap.put("user3", buildUserProfile("dup@test.com", "User3"));
        when(userUtilService.getUsersDataFromUserIds(anyString(), anyList(), anyList())).thenReturn(learnerMap);

        List<CohortUsers> result = service.getTopPerformers("rootOrg1", "content1", "noone", 5);

        assertEquals(1, result.size());
        assertEquals("dup@test.com", result.get(0).getEmail());
    }

    @Test
    void getActiveUsers_emptyBatchesListReturnsEmptyList() throws Exception {
        Map<String, Object> contentResult = new HashMap<>();
        contentResult.put(Constants.CONTENT, Arrays.asList(buildContentWithBatches(new ArrayList<>())));
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.RESULT, contentResult);
        when(contentService.searchLiveContent(anyString(), anyString())).thenReturn(contentResponse);

        List<CohortUsers> result = service.getActiveUsers("xAuth", "rootOrgId1", "rootOrg1", "content1", "user1", 5, true);

        assertTrue(result.isEmpty());
    }

    @Test
    void getActiveUsers_designationFallsBackToDesignationOtherWhenDesignationNull() throws Exception {
        Map<String, Object> batch = new HashMap<>();
        batch.put("batchId", "batch1");
        batch.put("status", 1);
        List<Map<String, Object>> batchesList = new ArrayList<>();
        batchesList.add(batch);
        Map<String, Object> contentResult = new HashMap<>();
        contentResult.put(Constants.CONTENT, Arrays.asList(buildContentWithBatches(batchesList)));
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.RESULT, contentResult);
        when(contentService.searchLiveContent(anyString(), anyString())).thenReturn(contentResponse);

        List<String> participantList = new ArrayList<>(Arrays.asList("user1"));
        when(contentService.getParticipantsList(anyString(), anyList())).thenReturn(participantList);

        SearchUserApiContent userContent = new SearchUserApiContent();
        userContent.setUserId("user1");
        userContent.setEmail("user1@test.com");
        userContent.setFirstName("User1");
        userContent.setChannel("ChannelX");
        SunbirdUserProfileDetail profileDetail = new SunbirdUserProfileDetail();
        SunbirdUserProfessionalDetail profDetail = new SunbirdUserProfessionalDetail();
        profDetail.setDesignation(null);
        profDetail.setDesignationOther("Alt Designation");
        profileDetail.setProfessionalDetails(Arrays.asList(profDetail));
        userContent.setProfileDetails(profileDetail);

        Map<String, Object> participantMap = new HashMap<>();
        participantMap.put("user1", userContent);
        when(userUtilService.getUsersDataFromUserIds(anyString(), anyList(), anyList())).thenReturn(participantMap);

        List<CohortUsers> result = service.getActiveUsers("xAuth", "rootOrgId1", "rootOrg1", "content1", "user1", 5, true);

        assertEquals(1, result.size());
        assertEquals("Alt Designation", result.get(0).getDepartment());
    }

    @Test
    void getActiveUsers_userDataFetchExceptionReturnsEmptyList() throws Exception {
        Map<String, Object> batch = new HashMap<>();
        batch.put("batchId", "batch1");
        batch.put("status", 1);
        List<Map<String, Object>> batchesList = new ArrayList<>();
        batchesList.add(batch);
        Map<String, Object> contentResult = new HashMap<>();
        contentResult.put(Constants.CONTENT, Arrays.asList(buildContentWithBatches(batchesList)));
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.RESULT, contentResult);
        when(contentService.searchLiveContent(anyString(), anyString())).thenReturn(contentResponse);

        List<String> participantList = new ArrayList<>(Arrays.asList("user1"));
        when(contentService.getParticipantsList(anyString(), anyList())).thenReturn(participantList);
        when(userUtilService.getUsersDataFromUserIds(anyString(), anyList(), anyList())).thenThrow(new RuntimeException("boom"));

        List<CohortUsers> result = service.getActiveUsers("xAuth", "rootOrgId1", "rootOrg1", "content1", "user1", 5, true);

        assertTrue(result.isEmpty());
    }

    @Test
    void autoEnrollmentInCourseV2_multipleBatchesActiveBatchSelectedSuccessfully() throws Exception {
        List<Map<String, Object>> batches = Arrays.asList(
                buildBatchMap("batch1", 1, false),
                buildBatchMap("batch2", 1, true));
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", batches));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        Map<String, Object> enrollResponse = new HashMap<>();
        enrollResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(enrollResponse);

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void autoEnrollmentInCourseV2_existingInactiveEnrollmentContinuesToNewEnrollment() throws Exception {
        List<Map<String, Object>> batches = Arrays.asList(buildBatchMap("batch1", 1, true));
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", batches));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));

        List<Map<String, Object>> activeEnrollments = new ArrayList<>();
        Map<String, Object> enrollment = new HashMap<>();
        enrollment.put(Constants.ACTIVE, false);
        enrollment.put(Constants.BATCH_ID, "batch1");
        activeEnrollments.add(enrollment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(activeEnrollments);

        Map<String, Object> enrollResponse = new HashMap<>();
        enrollResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(enrollResponse);

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void autoEnrollmentInCourseV2_batchDetailMissingBatchIdReturnsInvalidBatchError() throws Exception {
        List<Map<String, Object>> batches = Arrays.asList(buildBatchMap(null, 1, true));
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", batches));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid batch details", response.getParams().getErrmsg());
    }

    @Test
    void autoEnrollmentInCourseV2_enrollmentFailureWithNoParamsUsesDefaultErrorMessage() throws Exception {
        List<Map<String, Object>> batches = Arrays.asList(buildBatchMap("batch1", 1, true));
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", batches));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        Map<String, Object> enrollResponse = new HashMap<>();
        enrollResponse.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(enrollResponse);

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.BATCH_AUTO_ENROLL_ERROR_MSG, response.getParams().getErrmsg());
    }

    @Test
    void autoEnrollmentInCourseV2_enrollmentFailureFallsBackToAltErrMsgKey() throws Exception {
        List<Map<String, Object>> batches = Arrays.asList(buildBatchMap("batch1", 1, true));
        when(contentService.readContent(anyString())).thenReturn(buildAutoEnrollContentResponse("Course", batches));
        when(cbExtServerProperties.getContentTypeAutoEnrollAccepted()).thenReturn(Arrays.asList("Course"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        Map<String, Object> enrollResponse = new HashMap<>();
        enrollResponse.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        Map<String, Object> paramsMap = new HashMap<>();
        paramsMap.put("errMsg", "Alternate error message");
        enrollResponse.put(Constants.PARAMS, paramsMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(enrollResponse);

        SBApiResponse response = service.autoEnrollmentInCourseV2("token", "rootOrgId1", "rootOrg1", "content1", "user1", "en");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Alternate error message", response.getParams().getErrmsg());
    }
}
