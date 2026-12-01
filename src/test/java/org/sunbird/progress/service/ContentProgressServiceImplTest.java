package org.sunbird.progress.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SunbirdApiBatchResp;
import org.sunbird.common.model.SunbirdApiHierarchyResultContent;
import org.sunbird.common.model.SunbirdApiRequest;
import org.sunbird.common.model.SunbirdApiResp;
import org.sunbird.common.model.SunbirdApiRespParam;
import org.sunbird.common.model.SunbirdApiRespResult;
import org.sunbird.common.service.ContentServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.progress.model.ContentProgressInfo;
import org.sunbird.user.service.UserUtilityService;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ContentProgressServiceImplTest {

    @Mock private CbExtServerProperties cbExtServerProperties;
    @Mock private Producer kafkaProducer;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private UserUtilityService userUtilityService;
    @Mock private ContentServiceImpl contentServiceImpl;

    private ContentProgressServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new ContentProgressServiceImpl();
        setField("cbExtServerProperties", cbExtServerProperties);
        setField("kafkaProducer", kafkaProducer);
        setField("cassandraOperation", cassandraOperation);
        setField("userUtilityService", userUtilityService);
        setField("contentServiceImpl", contentServiceImpl);

        when(cbExtServerProperties.getSbApiKey()).thenReturn("api-key");
        when(cbExtServerProperties.getUpdateContentProgressKafkaTopic()).thenReturn("update-content-progress-topic");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = ContentProgressServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    // ---------- updateContentProgress ----------

    @Test
    void updateContentProgress_success() {
        SunbirdApiRequest request = new SunbirdApiRequest();
        request.setRequest(new HashMap<>());

        SBApiResponse response = service.updateContentProgress("token", request);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(kafkaProducer).push(eq("update-content-progress-topic"), anyMap());
    }

    @Test
    void updateContentProgress_exceptionReturnsInternalServerError() {
        doThrow(new RuntimeException("kafka down")).when(kafkaProducer).push(anyString(), any());
        SunbirdApiRequest request = new SunbirdApiRequest();

        SBApiResponse response = service.updateContentProgress("token", request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- getUserSessionDetailsAndCourseProgress ----------

    private ContentProgressInfo buildContentProgressInfo(List<String> userIds) {
        ContentProgressInfo info = new ContentProgressInfo();
        info.setBatchId("batch1");
        info.setCourseId("course1");
        info.setContentId(Collections.singletonList("content1"));
        info.setUserId(userIds);
        return info;
    }

    @Test
    void getUserSessionDetailsAndCourseProgress_withUserIdList_success() throws Exception {
        SunbirdApiRequest request = new SunbirdApiRequest();
        request.setRequest(buildContentProgressInfo(Collections.singletonList("user1")));

        List<Map<String, Object>> consumptionList = new ArrayList<>();
        Map<String, Object> consumption = new HashMap<>();
        consumption.put(Constants.USER_ID, "user1");
        consumption.put("contentid", "content1");
        consumption.put("status", "Completed");
        consumptionList.add(consumption);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD_COURSES), eq(Constants.USER_CONTENT_CONSUMPTION_v2), anyMap(), anyList()))
                .thenReturn(consumptionList);

        Map<String, Map<String, Object>> userDetails = new HashMap<>();
        Map<String, Object> userMap = new HashMap<>();
        userMap.put(Constants.USER_FIRST_NAME, "John");
        userDetails.put("user1", userMap);
        when(userUtilityService.getUserDetailsFromES(anyList(), anyList())).thenReturn(userDetails);

        SBApiResponse response = service.getUserSessionDetailsAndCourseProgress("token", request);

        assertEquals(1, response.getResult().get(Constants.COUNT));
        assertFalse(userMap.containsKey(Constants.USER_ID));
        assertTrue(userMap.containsKey("progressDetails"));
        List<?> progressDetails = (List<?>) userMap.get("progressDetails");
        assertEquals(1, progressDetails.size());
    }

    @Test
    void getUserSessionDetailsAndCourseProgress_withoutUserIdList_usesEnrollmentBatchLookup() throws Exception {
        SunbirdApiRequest request = new SunbirdApiRequest();
        request.setRequest(buildContentProgressInfo(null));

        List<Map<String, Object>> lookupList = new ArrayList<>();
        Map<String, Object> lookupRecord = new HashMap<>();
        lookupRecord.put(Constants.USER_ID, "user2");
        lookupRecord.put("active", true);
        lookupList.add(lookupRecord);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD_COURSES), eq(Constants.TABLE_ENROLMENT_BATCH_LOOKUP), anyMap(), anyList()))
                .thenReturn(lookupList);

        List<Map<String, Object>> consumptionList = new ArrayList<>();
        Map<String, Object> consumption = new HashMap<>();
        consumption.put(Constants.USER_ID, "user2");
        consumption.put("contentid", "content1");
        consumption.put("status", "InProgress");
        consumptionList.add(consumption);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD_COURSES), eq(Constants.USER_CONTENT_CONSUMPTION_v2), anyMap(), anyList()))
                .thenReturn(consumptionList);

        Map<String, Map<String, Object>> userDetails = new HashMap<>();
        userDetails.put("user2", new HashMap<>());
        // a user with no content progress entry, to hit the "else" branch with empty list
        userDetails.put("user3", new HashMap<>());
        when(userUtilityService.getUserDetailsFromES(anyList(), anyList())).thenReturn(userDetails);

        SBApiResponse response = service.getUserSessionDetailsAndCourseProgress("token", request);

        assertEquals(2, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getUserSessionDetailsAndCourseProgress_missingBatchIdReturnsBadRequest() {
        SunbirdApiRequest request = new SunbirdApiRequest();
        ContentProgressInfo info = new ContentProgressInfo();
        info.setCourseId("course1");
        info.setContentId(Collections.singletonList("content1"));
        request.setRequest(info);

        SBApiResponse response = service.getUserSessionDetailsAndCourseProgress("token", request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.CONTENT_PROGRESS_BATCH_ID_ERROR_MSG, response.getParams().getErrmsg());
    }

    @Test
    void getUserSessionDetailsAndCourseProgress_genericExceptionReturnsInternalServerError() throws Exception {
        SunbirdApiRequest request = new SunbirdApiRequest();
        request.setRequest(buildContentProgressInfo(Collections.singletonList("user1")));
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("cassandra down"));

        SBApiResponse response = service.getUserSessionDetailsAndCourseProgress("token", request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- updateContentAttendance ----------

    private SunbirdApiRequest buildAttendanceRequest(String externalContentId, String userId) {
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.EXTERNAL_CONTENT_ID, externalContentId);
        req.put(Constants.USER_ID, userId);
        SunbirdApiRequest request = new SunbirdApiRequest();
        request.setRequest(req);
        return request;
    }

    @Test
    void updateContentAttendance_courseIdNotFoundReturnsNotFound() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.KEYSPACE_EXTERNAL_INTEGRATION_COURSES), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.updateContentAttendance(buildAttendanceRequest("ext1", "user1"));

        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
        assertEquals(Constants.COURSE_ID_NOT_AVAILABLE_ERROR_MSG, response.getParams().getErrmsg());
    }

    @Test
    void updateContentAttendance_sessionIdNotFoundReturnsNotFound() {
        List<Map<String, Object>> courseRecords = new ArrayList<>();
        Map<String, Object> courseRecord = new HashMap<>();
        courseRecord.put("igot_content_id", "course1");
        courseRecords.add(courseRecord);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.KEYSPACE_EXTERNAL_INTEGRATION_COURSES), anyMap(), anyList()))
                .thenReturn(courseRecords);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq("sunbird_courses"), eq("user_enrolments"), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        // hierarchy call returns null -> extractSessionIdFromProgram returns null
        when(contentServiceImpl.getHeirarchyResponse(anyString())).thenReturn(null);

        SBApiResponse response = service.updateContentAttendance(buildAttendanceRequest("ext1", "user1"));

        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
        assertEquals(Constants.ACTIVE_SESSION_ID_NOT_AVAILABLE_ERROR_MSG, response.getParams().getErrmsg());
    }

    @Test
    void updateContentAttendance_success() {
        List<Map<String, Object>> courseRecords = new ArrayList<>();
        Map<String, Object> courseRecord = new HashMap<>();
        courseRecord.put("igot_content_id", "course1");
        courseRecords.add(courseRecord);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.KEYSPACE_EXTERNAL_INTEGRATION_COURSES), anyMap(), anyList()))
                .thenReturn(courseRecords);

        List<Map<String, Object>> enrolments = new ArrayList<>();
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("active", true);
        enrolment.put("batchId", "batch1");
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq("sunbird_courses"), eq("user_enrolments"), anyMap(), anyList()))
                .thenReturn(enrolments);

        SunbirdApiRespParam params = new SunbirdApiRespParam();
        params.setStatus("successful");
        SunbirdApiBatchResp batch = new SunbirdApiBatchResp();
        batch.setBatchId("batch1");
        Map<String, Object> sessionDetail = new HashMap<>();
        sessionDetail.put("sessionId", "session1");
        batch.setBatchAttributes(new HashMap<>());
        batch.getBatchAttributes().put("sessionDetails_v2", Collections.singletonList(sessionDetail));
        SunbirdApiHierarchyResultContent content = new SunbirdApiHierarchyResultContent();
        content.setBatches(Collections.singletonList(batch));
        SunbirdApiRespResult result = new SunbirdApiRespResult();
        result.setContent(content);
        SunbirdApiResp hierarchyResp = new SunbirdApiResp();
        hierarchyResp.setParams(params);
        hierarchyResp.setResult(result);
        when(contentServiceImpl.getHeirarchyResponse(anyString())).thenReturn(hierarchyResp);

        SBApiResponse response = service.updateContentAttendance(buildAttendanceRequest("ext1", "user1"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(kafkaProducer).push(eq("update-content-progress-topic"), anyMap());
    }

    @Test
    void updateContentAttendance_exceptionReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("cassandra down"));

        SBApiResponse response = service.updateContentAttendance(buildAttendanceRequest("ext1", "user1"));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- extractBatchId ----------

    @Test
    void extractBatchId_returnsActiveBatch() {
        List<Map<String, Object>> enrolments = new ArrayList<>();
        Map<String, Object> inactive = new HashMap<>();
        inactive.put("active", false);
        inactive.put("batchId", "batchInactive");
        Map<String, Object> active = new HashMap<>();
        active.put("active", true);
        active.put("batchId", "batchActive");
        enrolments.add(inactive);
        enrolments.add(active);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq("sunbird_courses"), eq("user_enrolments"), anyMap(), anyList()))
                .thenReturn(enrolments);

        Optional<String> result = service.extractBatchId("user1", "course1");

        assertTrue(result.isPresent());
        assertEquals("batchActive", result.get());
    }

    @Test
    void extractBatchId_noActiveEnrollmentReturnsEmpty() {
        List<Map<String, Object>> enrolments = new ArrayList<>();
        Map<String, Object> inactive = new HashMap<>();
        inactive.put("active", false);
        inactive.put("batchId", "batchInactive");
        enrolments.add(inactive);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq("sunbird_courses"), eq("user_enrolments"), anyMap(), anyList()))
                .thenReturn(enrolments);

        Optional<String> result = service.extractBatchId("user1", "course1");

        assertFalse(result.isPresent());
    }

    @Test
    void extractBatchId_noEnrolmentsReturnsEmpty() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq("sunbird_courses"), eq("user_enrolments"), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        Optional<String> result = service.extractBatchId("user1", "course1");

        assertFalse(result.isPresent());
    }

    // ---------- fetchIgotContentIdByExternalId ----------

    @Test
    void fetchIgotContentIdByExternalId_found() {
        List<Map<String, Object>> records = new ArrayList<>();
        Map<String, Object> record = new HashMap<>();
        record.put("igot_content_id", "course1");
        records.add(record);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.KEYSPACE_EXTERNAL_INTEGRATION_COURSES), anyMap(), anyList()))
                .thenReturn(records);

        String result = service.fetchIgotContentIdByExternalId("ext1");

        assertEquals("course1", result);
    }

    @Test
    void fetchIgotContentIdByExternalId_notFoundReturnsNull() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.KEYSPACE_EXTERNAL_INTEGRATION_COURSES), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        String result = service.fetchIgotContentIdByExternalId("ext1");

        assertNull(result);
    }
}
