package org.sunbird.progress.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SunbirdApiRequest;
import org.sunbird.common.service.ContentServiceImpl;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.progress.model.BatchEnrolment;
import org.sunbird.progress.model.MandatoryContentResponse;
import org.sunbird.progress.model.UserProgressRequest;
import org.sunbird.user.service.UserUtilityServiceImpl;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.when;

class MandatoryContentServiceImplTest {

    @Mock private OutboundRequestHandlerServiceImpl outboundReqService;
    @Mock private CbExtServerProperties cbExtServerProperties;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private UserUtilityServiceImpl userUtilService;
    @Mock private ContentServiceImpl contentService;

    private MandatoryContentServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new MandatoryContentServiceImpl(outboundReqService, cbExtServerProperties, cassandraOperation,
                userUtilService, contentService);

        when(cbExtServerProperties.getSbApiKey()).thenReturn("api-key");
        when(cbExtServerProperties.getCourseServiceHost()).thenReturn("http://host");
        when(cbExtServerProperties.getProgressReadEndPoint()).thenReturn("/progress");
        when(cbExtServerProperties.getBatchEnrolmentReturnSize()).thenReturn(100);
    }


    // ---------- getMandatoryContentStatusForUser ----------

    @Test
    void getMandatoryContentStatusForUser_noContentReturnsEmptyResponse() {
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_MANDATORY_USER_CONTENT), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        MandatoryContentResponse response = service.getMandatoryContentStatusForUser("token", "rootOrg1", "org1", "user1");

        assertFalse(response.isMandatoryCourseCompleted());
        assertNull(response.getContentDetails());
    }

    private List<Map<String, Object>> mandatoryContentList(float minProgress) {
        List<Map<String, Object>> contentList = new ArrayList<>();
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.CONTENT_ID, "content1");
        content.put("batchId", "batch1");
        content.put("minProgressForCompletion", minProgress);
        contentList.add(content);
        return contentList;
    }

    private Map<String, Object> outboundProgressResponse(String responseCode, Integer completionPercentage) {
        Map<String, Object> response = new HashMap<>();
        response.put("responseCode", responseCode);
        if (completionPercentage != null) {
            Map<String, Object> result = new HashMap<>();
            Map<String, Object> item = new HashMap<>();
            item.put("completionPercentage", completionPercentage);
            result.put("contentList", Collections.singletonList(item));
            response.put("result", result);
        }
        return response;
    }

    @Test
    void getMandatoryContentStatusForUser_completed() {
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_MANDATORY_USER_CONTENT), anyMap(), anyList()))
                .thenReturn(mandatoryContentList(50.0f));
        when(outboundReqService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(outboundProgressResponse("OK", 80));

        MandatoryContentResponse response = service.getMandatoryContentStatusForUser("token", "rootOrg1", "org1", "user1");

        assertTrue(response.isMandatoryCourseCompleted());
        assertEquals(80.0f, response.getContentDetails().get("content1").getUserProgress());
    }

    @Test
    void getMandatoryContentStatusForUser_notCompleted() {
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_MANDATORY_USER_CONTENT), anyMap(), anyList()))
                .thenReturn(mandatoryContentList(50.0f));
        when(outboundReqService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(outboundProgressResponse("OK", 20));

        MandatoryContentResponse response = service.getMandatoryContentStatusForUser("token", "rootOrg1", "org1", "user1");

        assertFalse(response.isMandatoryCourseCompleted());
    }

    // ---------- enrichProgressDetails ----------

    @Test
    void enrichProgressDetails_nonOkResponseLeavesProgressUnchanged() {
        MandatoryContentResponse response = new MandatoryContentResponse();
        org.sunbird.progress.model.MandatoryContentInfo info = new org.sunbird.progress.model.MandatoryContentInfo();
        info.setBatchId("batch1");
        response.addContentInfo("content1", info);
        when(outboundReqService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(outboundProgressResponse("FAILED", null));

        service.enrichProgressDetails("token", response, "user1");

        assertEquals(0.0f, response.getContentDetails().get("content1").getUserProgress());
    }

    @Test
    void enrichProgressDetails_exceptionIsCaughtAndLogged() {
        MandatoryContentResponse response = new MandatoryContentResponse();
        org.sunbird.progress.model.MandatoryContentInfo info = new org.sunbird.progress.model.MandatoryContentInfo();
        info.setBatchId("batch1");
        response.addContentInfo("content1", info);
        when(outboundReqService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("outbound call failed"));

        service.enrichProgressDetails("token", response, "user1");

        assertEquals(0.0f, response.getContentDetails().get("content1").getUserProgress());
    }

    // ---------- getUserProgress ----------

    private SunbirdApiRequest buildUserProgressRequest(String courseId, String batchId, List<String> userList) {
        UserProgressRequest requestData = new UserProgressRequest();
        requestData.setCourseId(courseId);
        BatchEnrolment batchEnrolment = new BatchEnrolment();
        batchEnrolment.setBatchId(batchId);
        batchEnrolment.setUserList(userList);
        requestData.setBatchList(Collections.singletonList(batchEnrolment));
        SunbirdApiRequest request = new SunbirdApiRequest();
        request.setRequest(requestData);
        return request;
    }

    private Map<String, Object> contentResponseWithLeafCount(int leafCount) {
        Map<String, Object> contentResponse = new HashMap<>();
        Map<String, Object> contentResult = new HashMap<>();
        contentResult.put(Constants.COUNT, 1);
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.LEAF_NODES_COUNT, leafCount);
        contentResult.put(Constants.CONTENT, Collections.singletonList(content));
        contentResponse.put(Constants.RESULT, contentResult);
        return contentResponse;
    }

    @Test
    void getUserProgress_invalidRequestReturnsFailed() {
        SunbirdApiRequest request = buildUserProgressRequest(null, "batch1", Collections.singletonList("userA"));

        Map<String, Object> result = service.getUserProgress(request, "token", "rootOrg1", "channel1");

        assertEquals(Constants.FAILED, result.get(Constants.STATUS));
        assertEquals("check your request params", result.get(Constants.MESSAGE));
    }

    @Test
    void getUserProgress_successWithExplicitUserList() {
        SunbirdApiRequest request = buildUserProgressRequest("course1", "batch1", Collections.singletonList("userA"));
        when(contentService.searchLiveContent(anyString(), anyString(), anyString())).thenReturn(contentResponseWithLeafCount(10));

        List<Map<String, Object>> enrolmentList = new ArrayList<>();
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.USER_ID_CONSTANT, "userA");
        enrolment.put(Constants.PROGRESS, 5);
        enrolmentList.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD_COURSES), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList(), anyInt()))
                .thenReturn(enrolmentList);

        Map<String, Object> userDetail = new HashMap<>();
        userDetail.put("firstName", "John");
        userDetail.put("channel", "channelA");
        Map<String, Object> userMap = new HashMap<>();
        userMap.put("userA", userDetail);
        when(userUtilService.getUsersDataFromUserIds(anyList(), anyList(), anyString())).thenReturn(userMap);

        Map<String, Object> result = service.getUserProgress(request, "token", "rootOrg1", "channel1");

        assertEquals(Constants.SUCCESSFUL, result.get(Constants.STATUS));
        List<Map<String, Object>> resultList = (List<Map<String, Object>>) result.get(Constants.RESULT);
        assertEquals(1, resultList.size());
        assertEquals(50, resultList.get(0).get(Constants.COMPLETION_PERCENTAGE));
        assertEquals(1, resultList.get(0).get(Constants.STATUS));
    }

    @Test
    void getUserProgress_successWithoutExplicitUserListFetchesFromCassandra() {
        SunbirdApiRequest request = buildUserProgressRequest("course1", "batch1", null);
        when(contentService.searchLiveContent(anyString(), anyString(), anyString())).thenReturn(contentResponseWithLeafCount(10));

        List<Map<String, Object>> usersEnrolledInBatch = new ArrayList<>();
        Map<String, Object> enrolledUser = new HashMap<>();
        enrolledUser.put(Constants.ACTIVE, true);
        enrolledUser.put(Constants.USER_ID_CONSTANT, "userB");
        usersEnrolledInBatch.add(enrolledUser);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD_COURSES), eq(Constants.TABLE_ENROLLMENT_BATCH_LOOKUP), anyMap(), anyList(), anyInt()))
                .thenReturn(usersEnrolledInBatch);

        List<Map<String, Object>> enrolmentList = new ArrayList<>();
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.USER_ID_CONSTANT, "userB");
        enrolment.put(Constants.PROGRESS, 0);
        enrolmentList.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD_COURSES), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList(), anyInt()))
                .thenReturn(enrolmentList);

        when(userUtilService.getUsersDataFromUserIds(anyList(), anyList(), anyString())).thenReturn(new HashMap<>());

        Map<String, Object> result = service.getUserProgress(request, "token", "rootOrg1", "channel1");

        assertEquals(Constants.SUCCESSFUL, result.get(Constants.STATUS));
        List<Map<String, Object>> resultList = (List<Map<String, Object>>) result.get(Constants.RESULT);
        assertEquals(0, resultList.get(0).get(Constants.COMPLETION_PERCENTAGE));
        assertEquals(0, resultList.get(0).get(Constants.STATUS));
    }

    @Test
    void getUserProgress_emptyBatchIdReturnsFailed() {
        SunbirdApiRequest request = buildUserProgressRequest("course1", "", Collections.singletonList("userA"));

        Map<String, Object> result = service.getUserProgress(request, "token", "rootOrg1", "channel1");

        assertEquals(Constants.FAILED, result.get(Constants.STATUS));
        assertEquals("check your request params", result.get(Constants.MESSAGE));
    }

    private Map<String, Object> contentResponseWithZeroCount() {
        Map<String, Object> contentResponse = new HashMap<>();
        Map<String, Object> contentResult = new HashMap<>();
        contentResult.put(Constants.COUNT, 0);
        contentResponse.put(Constants.RESULT, contentResult);
        return contentResponse;
    }

    @Test
    void getUserProgress_zeroCourseCountKeepsLeafCountZero() {
        SunbirdApiRequest request = buildUserProgressRequest("course1", "batch1", Collections.singletonList("userA"));
        when(contentService.searchLiveContent(anyString(), anyString(), anyString())).thenReturn(contentResponseWithZeroCount());

        List<Map<String, Object>> enrolmentList = new ArrayList<>();
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.USER_ID_CONSTANT, "userA");
        enrolment.put(Constants.PROGRESS, 0);
        enrolmentList.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD_COURSES), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList(), anyInt()))
                .thenReturn(enrolmentList);
        when(userUtilService.getUsersDataFromUserIds(anyList(), anyList(), anyString())).thenReturn(new HashMap<>());

        Map<String, Object> result = service.getUserProgress(request, "token", "rootOrg1", "channel1");

        assertEquals(Constants.SUCCESSFUL, result.get(Constants.STATUS));
        List<Map<String, Object>> resultList = (List<Map<String, Object>>) result.get(Constants.RESULT);
        assertEquals(0, resultList.get(0).get(Constants.COMPLETION_PERCENTAGE));
    }

    // ---------- appendUserDetails branches (via getUserProgress) ----------

    private Map<String, Object> userDetailWithProfile(String email, String designation, String designationOther) {
        Map<String, Object> userDetail = new HashMap<>();
        userDetail.put("firstName", "John");
        userDetail.put("channel", "channelA");
        Map<String, Object> profileDetails = new HashMap<>();
        if (email != null) {
            Map<String, Object> personalDetails = new HashMap<>();
            personalDetails.put(Constants.PRIMARY_EMAIL, email);
            profileDetails.put("personalDetails", personalDetails);
        }
        if (designation != null || designationOther != null) {
            Map<String, Object> professionalDetail = new HashMap<>();
            professionalDetail.put("designation", designation);
            professionalDetail.put("designationOther", designationOther);
            profileDetails.put("professionalDetails", Collections.singletonList(professionalDetail));
        }
        userDetail.put("profileDetails", profileDetails);
        return userDetail;
    }

    private Map<String, Object> runGetUserProgressWithUserDetail(Map<String, Object> userDetail) {
        SunbirdApiRequest request = buildUserProgressRequest("course1", "batch1", Collections.singletonList("userA"));
        when(contentService.searchLiveContent(anyString(), anyString(), anyString())).thenReturn(contentResponseWithLeafCount(10));

        List<Map<String, Object>> enrolmentList = new ArrayList<>();
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.USER_ID_CONSTANT, "userA");
        enrolment.put(Constants.PROGRESS, 5);
        enrolmentList.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD_COURSES), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList(), anyInt()))
                .thenReturn(enrolmentList);

        Map<String, Object> userMap = new HashMap<>();
        userMap.put("userA", userDetail);
        when(userUtilService.getUsersDataFromUserIds(anyList(), anyList(), anyString())).thenReturn(userMap);

        return service.getUserProgress(request, "token", "rootOrg1", "channel1");
    }

    @Test
    void appendUserDetails_emailAndDesignationAreSet() {
        Map<String, Object> result = runGetUserProgressWithUserDetail(userDetailWithProfile("john@example.com", "Engineer", null));

        List<Map<String, Object>> resultList = (List<Map<String, Object>>) result.get(Constants.RESULT);
        assertEquals("john@example.com", resultList.get(0).get(Constants.EMAIL));
        assertEquals("Engineer", resultList.get(0).get(Constants.DESIGNATION));
    }

    @Test
    void appendUserDetails_designationOtherUsedWhenDesignationBlank() {
        Map<String, Object> result = runGetUserProgressWithUserDetail(userDetailWithProfile(null, null, "Specialist"));

        List<Map<String, Object>> resultList = (List<Map<String, Object>>) result.get(Constants.RESULT);
        assertEquals("Specialist", resultList.get(0).get(Constants.DESIGNATION));
    }

    @Test
    void appendUserDetails_noDesignationDataSetsEmptyDesignation() {
        Map<String, Object> userDetail = new HashMap<>();
        userDetail.put("firstName", "John");
        userDetail.put("channel", "channelA");
        userDetail.put("profileDetails", new HashMap<>());

        Map<String, Object> result = runGetUserProgressWithUserDetail(userDetail);

        List<Map<String, Object>> resultList = (List<Map<String, Object>>) result.get(Constants.RESULT);
        assertEquals("", resultList.get(0).get(Constants.DESIGNATION));
    }

    @Test
    void getUserProgress_emptyBatchListReturnsFailed() {
        UserProgressRequest requestData = new UserProgressRequest();
        requestData.setCourseId("course1");
        requestData.setBatchList(new ArrayList<>());
        SunbirdApiRequest request = new SunbirdApiRequest();
        request.setRequest(requestData);

        Map<String, Object> result = service.getUserProgress(request, "token", "rootOrg1", "channel1");

        assertEquals(Constants.FAILED, result.get(Constants.STATUS));
        assertEquals("check your request params", result.get(Constants.MESSAGE));
    }

    @Test
    void getUserProgress_completionReachesHundredPercent() {
        SunbirdApiRequest request = buildUserProgressRequest("course1", "batch1", Collections.singletonList("userA"));
        when(contentService.searchLiveContent(anyString(), anyString(), anyString())).thenReturn(contentResponseWithLeafCount(5));

        List<Map<String, Object>> enrolmentList = new ArrayList<>();
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.USER_ID_CONSTANT, "userA");
        enrolment.put(Constants.PROGRESS, 10);
        enrolmentList.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD_COURSES), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList(), anyInt()))
                .thenReturn(enrolmentList);
        when(userUtilService.getUsersDataFromUserIds(anyList(), anyList(), anyString())).thenReturn(new HashMap<>());

        Map<String, Object> result = service.getUserProgress(request, "token", "rootOrg1", "channel1");

        List<Map<String, Object>> resultList = (List<Map<String, Object>>) result.get(Constants.RESULT);
        assertEquals(100, resultList.get(0).get(Constants.COMPLETION_PERCENTAGE));
        assertEquals(2, resultList.get(0).get(Constants.STATUS));
    }

    @Test
    void getUserProgress_truncatesResultsExceedingReturnSize() {
        when(cbExtServerProperties.getBatchEnrolmentReturnSize()).thenReturn(1);
        BatchEnrolment batch1 = new BatchEnrolment();
        batch1.setBatchId("batch1");
        batch1.setUserList(Collections.singletonList("userA"));
        BatchEnrolment batch2 = new BatchEnrolment();
        batch2.setBatchId("batch2");
        batch2.setUserList(Collections.singletonList("userB"));
        UserProgressRequest requestData = new UserProgressRequest();
        requestData.setCourseId("course1");
        requestData.setBatchList(Arrays.asList(batch1, batch2));
        SunbirdApiRequest request = new SunbirdApiRequest();
        request.setRequest(requestData);

        when(contentService.searchLiveContent(anyString(), anyString(), anyString())).thenReturn(contentResponseWithLeafCount(10));

        List<Map<String, Object>> enrolmentList = new ArrayList<>();
        Map<String, Object> enrolmentA = new HashMap<>();
        enrolmentA.put(Constants.USER_ID_CONSTANT, "userA");
        enrolmentA.put(Constants.PROGRESS, 5);
        Map<String, Object> enrolmentB = new HashMap<>();
        enrolmentB.put(Constants.USER_ID_CONSTANT, "userB");
        enrolmentB.put(Constants.PROGRESS, 5);
        enrolmentList.add(enrolmentA);
        enrolmentList.add(enrolmentB);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD_COURSES), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList(), anyInt()))
                .thenReturn(enrolmentList);
        when(userUtilService.getUsersDataFromUserIds(anyList(), anyList(), anyString())).thenReturn(new HashMap<>());

        Map<String, Object> result = service.getUserProgress(request, "token", "rootOrg1", "channel1");

        assertEquals(Constants.SUCCESSFUL, result.get(Constants.STATUS));
        List<Map<String, Object>> resultList = (List<Map<String, Object>>) result.get(Constants.RESULT);
        assertEquals(1, resultList.size());
    }

    @Test
    void getUserProgress_exceptionReturnsFailed() {
        SunbirdApiRequest request = buildUserProgressRequest("course1", "batch1", Collections.singletonList("userA"));
        when(contentService.searchLiveContent(anyString(), anyString(), anyString())).thenThrow(new RuntimeException("content service down"));

        Map<String, Object> result = service.getUserProgress(request, "token", "rootOrg1", "channel1");

        assertEquals(Constants.FAILED, result.get(Constants.STATUS));
    }

    // ---------- getUserProgressV2 ----------

    private Map<String, Object> buildUserProgressV2Request(String courseId, String batchId, Integer limit, Integer offset) {
        Map<String, Object> inner = new HashMap<>();
        if (courseId != null) inner.put(Constants.COURSE_ID, courseId);
        if (batchId != null) inner.put(Constants.BATCH_ID, batchId);
        if (limit != null) inner.put(Constants.LIMIT, limit);
        if (offset != null) inner.put(Constants.OFFSET, offset);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, inner);
        return request;
    }

    @Test
    void getUserProgressV2_emptyRequestBodyReturnsBadRequest() {
        Map<String, Object> request = new HashMap<>();

        SBApiResponse response = service.getUserProgressV2(request, "token", "rootOrg1", "channel1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("Invalid Request Body.", response.getParams().getErrmsg());
    }

    @Test
    void getUserProgressV2_missingParamsReturnsBadRequest() {
        Map<String, Object> request = buildUserProgressV2Request(null, "batch1", 10, 0);

        SBApiResponse response = service.getUserProgressV2(request, "token", "rootOrg1", "channel1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getUserProgressV2_limitExceedsMaxReturnsBadRequest() {
        Map<String, Object> request = buildUserProgressV2Request("course1", "batch1", 500, 0);
        when(contentService.searchLiveContent(anyString(), anyString(), anyString())).thenReturn(contentResponseWithLeafCount(10));
        when(cassandraOperation.getCountOfRecordByIdentifier(anyString(), anyString(), anyMap(), anyString())).thenReturn(5L);
        Map<String, Object> pageResponse = new HashMap<>();
        pageResponse.put(Constants.RESPONSE, new ArrayList<>());
        pageResponse.put(Constants.PAGE_ID, null);
        when(cassandraOperation.getRecordByIdentifierWithPage(anyString(), anyString(), anyMap(), isNull(), any(), anyInt()))
                .thenReturn(pageResponse);

        SBApiResponse response = service.getUserProgressV2(request, "token", "rootOrg1", "channel1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getUserProgressV2_success() {
        Map<String, Object> request = buildUserProgressV2Request("course1", "batch1", 10, 0);
        when(contentService.searchLiveContent(anyString(), anyString(), anyString())).thenReturn(contentResponseWithLeafCount(10));
        when(cassandraOperation.getCountOfRecordByIdentifier(anyString(), anyString(), anyMap(), anyString())).thenReturn(1L);

        List<Map<String, Object>> userCourses = new ArrayList<>();
        Map<String, Object> userCourse = new HashMap<>();
        userCourse.put(Constants.ACTIVE, true);
        userCourse.put(Constants.USER_ID, "userC");
        userCourses.add(userCourse);
        Map<String, Object> pageResponse = new HashMap<>();
        pageResponse.put(Constants.RESPONSE, userCourses);
        pageResponse.put(Constants.PAGE_ID, null);
        when(cassandraOperation.getRecordByIdentifierWithPage(anyString(), anyString(), anyMap(), isNull(), any(), anyInt()))
                .thenReturn(pageResponse);

        List<Map<String, Object>> enrolmentList = new ArrayList<>();
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.USER_ID_CONSTANT, "userC");
        enrolment.put(Constants.PROGRESS, 10);
        enrolmentList.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD_COURSES), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList(), anyInt()))
                .thenReturn(enrolmentList);

        when(userUtilService.getUsersDataFromUserIds(anyList(), anyList(), anyString())).thenReturn(new HashMap<>());

        SBApiResponse response = service.getUserProgressV2(request, "token", "rootOrg1", "channel1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void getUserProgressV2_exceptionReturnsBadRequest() {
        Map<String, Object> request = buildUserProgressV2Request("course1", "batch1", 10, 0);
        when(contentService.searchLiveContent(anyString(), anyString(), anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.getUserProgressV2(request, "token", "rootOrg1", "channel1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- getBatchParticipantsByPage ----------

    @Test
    void getBatchParticipantsByPage_collectsActiveUsersUpToLimit() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.LIMIT, 2);
        request.put(Constants.OFFSET, 0);

        when(cassandraOperation.getCountOfRecordByIdentifier(anyString(), anyString(), anyMap(), anyString())).thenReturn(5L);

        List<Map<String, Object>> userCourses = new ArrayList<>();
        Map<String, Object> u1 = new HashMap<>();
        u1.put(Constants.ACTIVE, true);
        u1.put(Constants.USER_ID, "u1");
        Map<String, Object> u2 = new HashMap<>();
        u2.put(Constants.ACTIVE, true);
        u2.put(Constants.USER_ID, "u2");
        Map<String, Object> u3 = new HashMap<>();
        u3.put(Constants.ACTIVE, false);
        u3.put(Constants.USER_ID, "u3");
        userCourses.add(u1);
        userCourses.add(u2);
        userCourses.add(u3);

        Map<String, Object> pageResponse = new HashMap<>();
        pageResponse.put(Constants.RESPONSE, userCourses);
        pageResponse.put(Constants.PAGE_ID, null);
        when(cassandraOperation.getRecordByIdentifierWithPage(anyString(), anyString(), anyMap(), isNull(), any(), anyInt()))
                .thenReturn(pageResponse);

        Map<String, Object> result = service.getBatchParticipantsByPage(request);

        assertEquals(5L, result.get(Constants.COUNT));
        List<String> users = (List<String>) result.get(Constants.USERS_LIST);
        assertEquals(2, users.size());
        assertTrue(users.contains("u1"));
        assertTrue(users.contains("u2"));
    }

    @Test
    void getBatchParticipantsByPage_noUsersFoundBreaksEarly() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.LIMIT, 10);
        request.put(Constants.OFFSET, 0);

        when(cassandraOperation.getCountOfRecordByIdentifier(anyString(), anyString(), anyMap(), anyString())).thenReturn(0L);

        Map<String, Object> pageResponse = new HashMap<>();
        pageResponse.put(Constants.RESPONSE, new ArrayList<>());
        pageResponse.put(Constants.PAGE_ID, null);
        when(cassandraOperation.getRecordByIdentifierWithPage(anyString(), anyString(), anyMap(), isNull(), any(), anyInt()))
                .thenReturn(pageResponse);

        Map<String, Object> result = service.getBatchParticipantsByPage(request);

        assertEquals(0L, result.get(Constants.COUNT));
        List<String> users = (List<String>) result.get(Constants.USERS_LIST);
        assertTrue(users.isEmpty());
    }

    @Test
    void getBatchParticipantsByPage_offsetSkipsRecords() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.LIMIT, 1);
        request.put(Constants.OFFSET, 1);

        when(cassandraOperation.getCountOfRecordByIdentifier(anyString(), anyString(), anyMap(), anyString())).thenReturn(2L);

        List<Map<String, Object>> userCourses = new ArrayList<>();
        Map<String, Object> u1 = new HashMap<>();
        u1.put(Constants.ACTIVE, true);
        u1.put(Constants.USER_ID, "u1");
        Map<String, Object> u2 = new HashMap<>();
        u2.put(Constants.ACTIVE, true);
        u2.put(Constants.USER_ID, "u2");
        userCourses.add(u1);
        userCourses.add(u2);

        Map<String, Object> pageResponse = new HashMap<>();
        pageResponse.put(Constants.RESPONSE, userCourses);
        pageResponse.put(Constants.PAGE_ID, null);
        when(cassandraOperation.getRecordByIdentifierWithPage(anyString(), anyString(), anyMap(), isNull(), any(), anyInt()))
                .thenReturn(pageResponse);

        Map<String, Object> result = service.getBatchParticipantsByPage(request);

        List<String> users = (List<String>) result.get(Constants.USERS_LIST);
        assertEquals(1, users.size());
        assertTrue(users.contains("u2"));
    }

    @Test
    void getBatchParticipantsByPage_multiplePagesAggregatesUsers() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.BATCH_ID, "batch1");
        request.put(Constants.COURSE_ID, "course1");
        request.put(Constants.LIMIT, 5);
        request.put(Constants.OFFSET, 0);

        when(cassandraOperation.getCountOfRecordByIdentifier(anyString(), anyString(), anyMap(), anyString())).thenReturn(2L);

        Map<String, Object> u1 = new HashMap<>();
        u1.put(Constants.ACTIVE, true);
        u1.put(Constants.USER_ID, "u1");
        Map<String, Object> pageResponse1 = new HashMap<>();
        pageResponse1.put(Constants.RESPONSE, Collections.singletonList(u1));
        pageResponse1.put(Constants.PAGE_ID, "page2");

        Map<String, Object> u2 = new HashMap<>();
        u2.put(Constants.ACTIVE, true);
        u2.put(Constants.USER_ID, "u2");
        Map<String, Object> pageResponse2 = new HashMap<>();
        pageResponse2.put(Constants.RESPONSE, Collections.singletonList(u2));
        pageResponse2.put(Constants.PAGE_ID, null);

        when(cassandraOperation.getRecordByIdentifierWithPage(anyString(), anyString(), anyMap(), isNull(), any(), anyInt()))
                .thenReturn(pageResponse1, pageResponse2);

        Map<String, Object> result = service.getBatchParticipantsByPage(request);

        List<String> users = (List<String>) result.get(Constants.USERS_LIST);
        assertEquals(2, users.size());
        assertTrue(users.contains("u1"));
        assertTrue(users.contains("u2"));
    }
}
