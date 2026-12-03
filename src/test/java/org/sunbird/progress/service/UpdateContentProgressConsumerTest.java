package org.sunbird.progress.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.web.client.RestTemplate;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.config.PropertiesConfig;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class UpdateContentProgressConsumerTest {

    @Mock
    private OutboundRequestHandlerServiceImpl outboundReqService;

    @Mock
    private CbExtServerProperties cbExtServerProperties;

    @Mock
    private CassandraOperation cassandraOperation;

    @Mock
    private PropertiesConfig configuration;

    @Mock
    private RestTemplate restTemplate;

    private UpdateContentProgressConsumer consumer;

    private final ObjectMapper realMapper = new ObjectMapper();

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        consumer = new UpdateContentProgressConsumer();
        setField("outboundReqService", outboundReqService);
        setField("cbExtServerProperties", cbExtServerProperties);
        setField("cassandraOperation", cassandraOperation);
        setField("configuration", configuration);
        setField("restTemplate", restTemplate);
        setField("mapper", new ObjectMapper());

        when(cbExtServerProperties.getCourseServiceHost()).thenReturn("http://course-service");
        when(cbExtServerProperties.getProgressUpdateEndPoint()).thenReturn("/progress");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = UpdateContentProgressConsumer.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(consumer, value);
    }

    private Object invokePrivate(String methodName, Class<?>[] paramTypes, Object... args) throws Throwable {
        Method method = UpdateContentProgressConsumer.class.getDeclaredMethod(methodName, paramTypes);
        method.setAccessible(true);
        try {
            return method.invoke(consumer, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private void invokeProcess(String data) throws Throwable {
        invokePrivate("processUpdateContentProgressConsumer", new Class[]{String.class}, data);
    }

    private void invokeSendNotificationToLearner(Map<String, String> details) throws Throwable {
        invokePrivate("sendNotificationToLearner", new Class[]{Map.class}, details);
    }

    private void invokeSendNotification(Map<String, Object> request) throws Throwable {
        invokePrivate("sendNotification", new Class[]{Map.class}, request);
    }

    private Object invokeConstructEmailTemplate(String templateName, Map<String, Object> params) throws Throwable {
        return invokePrivate("constructEmailTemplate", new Class[]{String.class, Map.class}, templateName, params);
    }

    private Map<String, Object> buildContent(String batchId, String courseId) {
        Map<String, Object> content = new HashMap<>();
        content.put("status", 2);
        content.put(Constants.BATCH_ID, batchId);
        content.put(Constants.COURSE_ID, courseId);
        content.put("contentId", "session1");
        return content;
    }

    private String buildRequestJson(Map<String, Object> content) throws Exception {
        Map<String, Object> learner = new HashMap<>();
        learner.put(Constants.USER_ID, "user1");
        learner.put("contents", Collections.singletonList(content));

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put("request", Collections.singletonList(learner));

        Map<String, Object> root = new HashMap<>();
        root.put("requestBody", requestBody);
        root.put("headersValues", Collections.singletonMap("Content-Type", "application/json"));

        return realMapper.writeValueAsString(root);
    }

    private void stubBatchAndCourseLookups() {
        Map<String, Object> batchDetails = new HashMap<>();
        batchDetails.put(Constants.NAME, "Batch Name");
        batchDetails.put("batch_attributes",
                "{\"sessionDetails_v2\":[{\"sessionId\":\"session1\",\"endTime\":\"18:00\",\"title\":\"Session Title\",\"startTime\":\"16:00\",\"startDate\":\"2024-01-01\"}]}");
        when(cassandraOperation.getRecordsByProperties(org.mockito.ArgumentMatchers.eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_COURSE_BATCH), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchDetails));

        Map<String, Object> hierarchyRecord = new HashMap<>();
        hierarchyRecord.put("hierarchy", "{\"name\":\"Course Name\"}");
        when(configuration.getHierarchyStoreKeyspaceName()).thenReturn("sunbird_hierarchy");
        when(cassandraOperation.getRecordsByProperties(org.mockito.ArgumentMatchers.eq("sunbird_hierarchy"),
                org.mockito.ArgumentMatchers.eq(Constants.CONTENT_HIERARCHY), anyMap(), any()))
                .thenReturn(Collections.singletonList(hierarchyRecord));
    }

    private Map<String, Object> buildSearchProfileSuccessResponse() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put("firstname", "John");
        personalDetails.put(Constants.PRIMARY_EMAIL, "john@example.com");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);

        Map<String, Object> content = new HashMap<>();
        content.put(Constants.PROFILE_DETAILS, profileDetails);

        Map<String, Object> response = new HashMap<>();
        response.put(Constants.CONTENT, Collections.singletonList(content));

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, response);

        Map<String, Object> searchResp = new HashMap<>();
        searchResp.put(Constants.RESPONSE_CODE, "OK");
        searchResp.put(Constants.RESULT, result);
        return searchResp;
    }

    // ---------- updateContentProgressConsumer (public listener) ----------

    @Test
    void updateContentProgressConsumer_blankValue_noProcessing() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "key", "");

        consumer.updateContentProgressConsumer(record);

        verifyNoInteractions(outboundReqService);
    }

    @Test
    void updateContentProgressConsumer_nullValue_noProcessing() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "key", null);

        consumer.updateContentProgressConsumer(record);

        verifyNoInteractions(outboundReqService);
    }

    @Test
    void updateContentProgressConsumer_valueAccessThrows_isCaughtAndLogged() {
        @SuppressWarnings("unchecked")
        ConsumerRecord<String, String> record = mock(ConsumerRecord.class);
        when(record.value()).thenThrow(new RuntimeException("boom"));

        assertDoesNotThrow(() -> consumer.updateContentProgressConsumer(record));
        verifyNoInteractions(outboundReqService);
    }

    @Test
    void updateContentProgressConsumer_validValue_eventuallyInvokesPatch() throws Exception {
        stubBatchAndCourseLookups();
        Map<String, Object> patchResponse = new HashMap<>();
        patchResponse.put("responseCode", "FAILED");
        when(outboundReqService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(patchResponse);

        String json = buildRequestJson(buildContent("batch1", "course1"));
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "key", json);

        consumer.updateContentProgressConsumer(record);

        verify(outboundReqService, timeout(2000)).fetchResultUsingPatch(anyString(), any(), anyMap());
    }

    // ---------- processUpdateContentProgressConsumer (private) ----------

    @Test
    void processUpdateContentProgressConsumer_malformedJson_isCaughtAndLogged() throws Throwable {
        invokeProcess("not-a-valid-json");

        verifyNoInteractions(outboundReqService);
    }

    @Test
    void processUpdateContentProgressConsumer_patchFails_doesNotSendNotification() throws Throwable {
        stubBatchAndCourseLookups();
        Map<String, Object> patchResponse = new HashMap<>();
        patchResponse.put("responseCode", "FAILED");
        when(outboundReqService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(patchResponse);

        invokeProcess(buildRequestJson(buildContent("batch1", "course1")));

        verify(outboundReqService, never()).fetchResultUsingPost(anyString(), any(), any());
    }

    @Test
    void processUpdateContentProgressConsumer_fullSuccessPath_sendsNotification() throws Throwable {
        stubBatchAndCourseLookups();
        Map<String, Object> patchResponse = new HashMap<>();
        patchResponse.put("responseCode", "OK");
        when(outboundReqService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(patchResponse);

        when(outboundReqService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(buildSearchProfileSuccessResponse());

        when(configuration.getLmsServiceHost()).thenReturn("http://lms");
        when(configuration.getLmsUserSearchEndPoint()).thenReturn("/search");
        when(configuration.getAttendanceNotificationMailBody()).thenReturn(
                "Session: #session_name Program: #blended_program_name Date: #session_date Start: #session_start_time End: #session_end_time Attendance: #attendance");
        when(configuration.getSupportEmail()).thenReturn("support@example.com");
        when(configuration.getNotificationEmailTemplate()).thenReturn("attendance-template");
        when(configuration.getNotifyServiceHost()).thenReturn("http://notify");
        when(configuration.getNotifyServicePath()).thenReturn("/send");

        Map<String, Object> templateRecord = new HashMap<>();
        templateRecord.put(Constants.TEMPLATE, "Hello $name, body: $body");
        when(cassandraOperation.getRecordsByProperties(org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_EMAIL_TEMPLATE), anyMap(), any()))
                .thenReturn(Collections.singletonList(templateRecord));

        invokeProcess(buildRequestJson(buildContent("batch1", "course1")));

        verify(outboundReqService, timeout(2000).times(2)).fetchResultUsingPost(anyString(), any(), any());
    }

    // ---------- getMailNotificationDetails (public) ----------

    @Test
    void getMailNotificationDetails_withoutCourseOrBatch_skipsLookup() {
        Map<String, Object> content = buildContent("", "");

        Map<String, String> result = consumer.getMailNotificationDetails(content);

        assertEquals("2", result.get(Constants.STATUS));
        assertEquals("", result.get(Constants.BATCH_NAME));
        assertEquals("", result.get(Constants.COURSE_NAME));
        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void getMailNotificationDetails_withCourseAndBatch_populatesDetails() {
        stubBatchAndCourseLookups();

        Map<String, String> result = consumer.getMailNotificationDetails(buildContent("batch1", "course1"));

        assertEquals("Batch Name", result.get(Constants.BATCH_NAME));
        assertEquals("Course Name", result.get(Constants.COURSE_NAME));
        assertEquals("Session Title", result.get(Constants.SESSION_NAME));
    }

    @Test
    void getMailNotificationDetails_malformedHierarchyJson_courseNameStaysEmpty() {
        Map<String, Object> batchDetails = new HashMap<>();
        batchDetails.put(Constants.NAME, "Batch Name");
        batchDetails.put("batch_attributes",
                "{\"sessionDetails_v2\":[{\"sessionId\":\"session1\",\"endTime\":\"18:00\",\"title\":\"Session Title\",\"startTime\":\"16:00\",\"startDate\":\"2024-01-01\"}]}");
        when(cassandraOperation.getRecordsByProperties(org.mockito.ArgumentMatchers.eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_COURSE_BATCH), anyMap(), any()))
                .thenReturn(Collections.singletonList(batchDetails));

        Map<String, Object> hierarchyRecord = new HashMap<>();
        hierarchyRecord.put("hierarchy", "not-valid-json");
        when(configuration.getHierarchyStoreKeyspaceName()).thenReturn("sunbird_hierarchy");
        when(cassandraOperation.getRecordsByProperties(org.mockito.ArgumentMatchers.eq("sunbird_hierarchy"),
                org.mockito.ArgumentMatchers.eq(Constants.CONTENT_HIERARCHY), anyMap(), any()))
                .thenReturn(Collections.singletonList(hierarchyRecord));

        Map<String, String> result = consumer.getMailNotificationDetails(buildContent("batch1", "course1"));

        assertEquals("", result.get(Constants.COURSE_NAME));
    }

    // ---------- getUserDetails (public) ----------

    @Test
    void getUserDetails_success_returnsNameAndEmail() {
        when(outboundReqService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(buildSearchProfileSuccessResponse());
        when(configuration.getLmsServiceHost()).thenReturn("http://lms");
        when(configuration.getLmsUserSearchEndPoint()).thenReturn("/search");

        Set<String> ids = new HashSet<>();
        ids.add("user1");
        Map<String, String> details = consumer.getUserDetails(ids);

        assertEquals("John", details.get(Constants.FIRST_NAME));
        assertEquals("john@example.com", details.get(Constants.EMAIL));
    }

    @Test
    void getUserDetails_nonOkResponseCode_returnsEmptyMap() {
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundReqService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(resp);
        when(configuration.getLmsServiceHost()).thenReturn("http://lms");
        when(configuration.getLmsUserSearchEndPoint()).thenReturn("/search");

        Map<String, String> details = consumer.getUserDetails(Collections.singleton("user1"));

        assertTrue(details.isEmpty());
    }

    @Test
    void getUserDetails_emptyContents_returnsEmptyMap() {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.CONTENT, new ArrayList<>());
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, response);
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, "OK");
        resp.put(Constants.RESULT, result);

        when(outboundReqService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(resp);
        when(configuration.getLmsServiceHost()).thenReturn("http://lms");
        when(configuration.getLmsUserSearchEndPoint()).thenReturn("/search");

        Map<String, String> details = consumer.getUserDetails(Collections.singleton("user1"));

        assertTrue(details.isEmpty());
    }

    @Test
    void getUserDetails_exceptionThrowsRuntimeException() {
        when(outboundReqService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenThrow(new RuntimeException("search service down"));
        when(configuration.getLmsServiceHost()).thenReturn("http://lms");
        when(configuration.getLmsUserSearchEndPoint()).thenReturn("/search");

        assertThrows(RuntimeException.class, () -> consumer.getUserDetails(Collections.singleton("user1")));
    }

    // ---------- sendNotificationToLearner (private) ----------

    @Test
    void sendNotificationToLearner_presentStatus_buildsAttendancePresent() throws Throwable {
        when(outboundReqService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(buildSearchProfileSuccessResponse());
        when(configuration.getLmsServiceHost()).thenReturn("http://lms");
        when(configuration.getLmsUserSearchEndPoint()).thenReturn("/search");
        when(configuration.getAttendanceNotificationMailBody()).thenReturn("Attendance: #attendance");
        when(configuration.getSupportEmail()).thenReturn("support@example.com");
        when(configuration.getNotificationEmailTemplate()).thenReturn("attendance-template");
        when(configuration.getNotifyServiceHost()).thenReturn("http://notify");
        when(configuration.getNotifyServicePath()).thenReturn("/send");

        Map<String, Object> templateRecord = new HashMap<>();
        templateRecord.put(Constants.TEMPLATE, "Hello $name");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(templateRecord));

        Map<String, String> details = new HashMap<>();
        details.put(Constants.STATUS, "2");
        details.put(Constants.USER_ID, "user1");
        details.put(Constants.SESSION_NAME, "Session 1");
        details.put(Constants.COURSE_NAME, "Course 1");
        details.put(Constants.START_DATE, "2024-01-01");
        details.put(Constants.START_TIME, "10:00");
        details.put(Constants.END_TIME, "11:00");

        invokeSendNotificationToLearner(details);

        verify(outboundReqService, timeout(2000)).fetchResultUsingPost(
                org.mockito.ArgumentMatchers.contains("/send"), any(), org.mockito.ArgumentMatchers.isNull());
    }

    @Test
    void sendNotificationToLearner_absentStatus_doesNotThrow() throws Throwable {
        when(outboundReqService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(buildSearchProfileSuccessResponse());
        when(configuration.getLmsServiceHost()).thenReturn("http://lms");
        when(configuration.getLmsUserSearchEndPoint()).thenReturn("/search");
        when(configuration.getAttendanceNotificationMailBody()).thenReturn("Attendance: #attendance");
        when(configuration.getSupportEmail()).thenReturn("support@example.com");
        when(configuration.getNotificationEmailTemplate()).thenReturn("attendance-template");
        when(configuration.getNotifyServiceHost()).thenReturn("http://notify");
        when(configuration.getNotifyServicePath()).thenReturn("/send");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());

        Map<String, String> details = new HashMap<>();
        details.put(Constants.STATUS, "0");
        details.put(Constants.USER_ID, "user1");
        details.put(Constants.SESSION_NAME, "Session 1");
        details.put(Constants.COURSE_NAME, "Course 1");
        details.put(Constants.START_DATE, "2024-01-01");
        details.put(Constants.START_TIME, "10:00");
        details.put(Constants.END_TIME, "11:00");

        assertDoesNotThrow(() -> invokeSendNotificationToLearner(details));
    }

    // ---------- sendNotification (private) ----------

    @Test
    void sendNotification_success_logsResponse() throws Throwable {
        when(configuration.getNotifyServiceHost()).thenReturn("http://notify");
        when(configuration.getNotifyServicePath()).thenReturn("/send");
        when(outboundReqService.fetchResultUsingPost(anyString(), any(), org.mockito.ArgumentMatchers.isNull()))
                .thenReturn(new HashMap<>());

        assertDoesNotThrow(() -> invokeSendNotification(new HashMap<>()));
    }

    @Test
    void sendNotification_exceptionIsCaughtAndLogged() throws Throwable {
        when(configuration.getNotifyServiceHost()).thenReturn("http://notify");
        when(configuration.getNotifyServicePath()).thenReturn("/send");
        when(outboundReqService.fetchResultUsingPost(anyString(), any(), org.mockito.ArgumentMatchers.isNull()))
                .thenThrow(new RuntimeException("notify service down"));

        assertDoesNotThrow(() -> invokeSendNotification(new HashMap<>()));
    }

    // ---------- constructEmailTemplate (private) ----------

    @Test
    void constructEmailTemplate_success_returnsMergedHtml() throws Throwable {
        Map<String, Object> templateRecord = new HashMap<>();
        templateRecord.put(Constants.TEMPLATE, "Hello $name");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(Collections.singletonList(templateRecord));

        Map<String, Object> params = new HashMap<>();
        params.put("name", "John");

        Object result = invokeConstructEmailTemplate("template1", params);

        assertEquals("Hello John", result);
    }

    @Test
    void constructEmailTemplate_exceptionIsCaughtAndReturnsEmptyString() throws Throwable {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenThrow(new RuntimeException("db down"));

        Object result = invokeConstructEmailTemplate("template1", new HashMap<>());

        assertEquals("", result);
    }
}
