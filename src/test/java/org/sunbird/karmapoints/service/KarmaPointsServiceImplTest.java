package org.sunbird.karmapoints.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.karmapoints.model.ClaimKarmaPointsRequest;
import org.sunbird.karmapoints.model.KarmaPointsRequest;

class KarmaPointsServiceImplTest {

    private static final String UNIFIED_TOPIC = "dev.karma.points.unified.v2.event";
    private static final String OLD_CLAIM_TOPIC = "dev.user.claim.acbp.karma.points";
    private static final String USER_ID = "user-123";
    private static final String COURSE_ID = "do_course_1";

    @Mock
    private CassandraOperation cassandraOperation;

    @Mock
    private CbExtServerProperties serverProperties;

    @Mock
    private Producer kafkaProducer;

    private KarmaPointsServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new KarmaPointsServiceImpl(cassandraOperation, serverProperties, kafkaProducer);
        when(serverProperties.getKarmaPointsUnifiedEventTopic()).thenReturn(UNIFIED_TOPIC);
        when(serverProperties.getKafkaEventEnvelopeVersion()).thenReturn(2);
    }

    // ---------- fetchKarmaPointsData ----------

    @Test
    void fetchKarmaPointsData_withOffset_usesProvidedLimitAndOffset() {
        KarmaPointsRequest request = new KarmaPointsRequest();
        request.setLimit(10);
        request.setOffset(1700000000000L);

        List<Map<String, Object>> records = new ArrayList<>();
        Map<String, Object> rec = new HashMap<>();
        rec.put(Constants.DB_COLUMN_CREDIT_DATE, new Date(1700000000000L));
        records.add(rec);

        when(cassandraOperation.getKarmaPointsRecordsByPropertiesWithPaginationList(
                eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_KARMA_POINTS), anyMap(), anyList(),
                eq(10), any(Date.class), eq(Constants.CONTEXT_ID), any(Date.class)))
                .thenReturn(records);
        when(cassandraOperation.getRecordCountWithUserId(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.USER_KARMA_POINTS), anyString(), any(Date.class))).thenReturn(5L);

        Map<String, Object> result = service.fetchKarmaPointsData("user1", request);

        assertEquals(5L, result.get(Constants.COUNT));
        List<Map<String, Object>> kpList = (List<Map<String, Object>>) result.get(Constants.KARMA_POINTS_LIST);
        assertEquals(1, kpList.size());
        // The credit_date value should have been converted from Date to long millis.
        assertEquals(1700000000000L, kpList.get(0).get(Constants.DB_COLUMN_CREDIT_DATE));
    }

    @Test
    void fetchKarmaPointsData_zeroOffsetAndLimit_usesDefaultLimitAndStartOfDay() {
        KarmaPointsRequest request = new KarmaPointsRequest();
        request.setLimit(0);
        request.setOffset(0L);

        when(serverProperties.getKarmaPointsLimit()).thenReturn(25);
        when(cassandraOperation.getKarmaPointsRecordsByPropertiesWithPaginationList(
                anyString(), anyString(), anyMap(), anyList(), eq(25), any(Date.class), anyString(), any(Date.class)))
                .thenReturn(Collections.emptyList());
        when(cassandraOperation.getRecordCountWithUserId(anyString(), anyString(), anyString(), any(Date.class)))
                .thenReturn(0L);

        Map<String, Object> result = service.fetchKarmaPointsData("user1", request);

        assertEquals(0L, result.get(Constants.COUNT));
        assertTrue(((List<?>) result.get(Constants.KARMA_POINTS_LIST)).isEmpty());
        verify(serverProperties).getKarmaPointsLimit();
    }

    @Test
    void fetchKarmaPointsData_recordWithoutCreditDateField_defaultsToZero() {
        KarmaPointsRequest request = new KarmaPointsRequest();
        request.setLimit(5);
        request.setOffset(1700000000000L);

        List<Map<String, Object>> records = new ArrayList<>();
        Map<String, Object> rec = new HashMap<>();
        rec.put("someOtherField", "value");
        records.add(rec);

        when(cassandraOperation.getKarmaPointsRecordsByPropertiesWithPaginationList(
                anyString(), anyString(), anyMap(), anyList(), eq(5), any(Date.class), anyString(), any(Date.class)))
                .thenReturn(records);
        when(cassandraOperation.getRecordCountWithUserId(anyString(), anyString(), anyString(), any(Date.class)))
                .thenReturn(1L);

        Map<String, Object> result = service.fetchKarmaPointsData("user1", request);

        List<Map<String, Object>> kpList = (List<Map<String, Object>>) result.get(Constants.KARMA_POINTS_LIST);
        assertEquals(0L, kpList.get(0).get(Constants.DB_COLUMN_CREDIT_DATE));
    }

    // ---------- fetchKarmaPointsUserCourse ----------

    @Test
    void fetchKarmaPointsUserCourse_emptyLookupList_returnsEmptyResultMap() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.CONTEXT_ID_CAMEL, "ctx1");
        filters.put(Constants.CONTEXT_TYPE_CAMEL, "course");
        Map<String, Object> req = new HashMap<>();
        req.put("filters", filters);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put("request", req);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_KARMA_POINTS_LOOK_UP), anyMap(), eq(null)))
                .thenReturn(Collections.emptyList());

        Map<String, Object> result = service.fetchKarmaPointsUserCourse("user1", requestBody);

        assertTrue(result.isEmpty());
    }

    @Test
    void fetchKarmaPointsUserCourse_withMatchingLookupAndUserKp_returnsFirstRecord() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.CONTEXT_ID_CAMEL, "ctx1");
        filters.put(Constants.CONTEXT_TYPE_CAMEL, "course");
        Map<String, Object> req = new HashMap<>();
        req.put("filters", filters);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put("request", req);

        Map<String, Object> lookupRow = new HashMap<>();
        lookupRow.put(Constants.DB_COLUMN_OPERATION_TYPE, Constants.COURSE_COMPLETION);
        lookupRow.put(Constants.DB_COLUMN_CREDIT_DATE, new Date(1700000000000L));

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_KARMA_POINTS_LOOK_UP), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(lookupRow));

        Map<String, Object> userKpRow = new HashMap<>();
        userKpRow.put("points", 100);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_KARMA_POINTS), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userKpRow));

        Map<String, Object> result = service.fetchKarmaPointsUserCourse("user1", requestBody);

        Map<String, Object> kpResult = (Map<String, Object>) result.get(Constants.KARMA_POINTS_LIST);
        assertEquals(100, kpResult.get("points"));
    }

    @Test
    void fetchKarmaPointsUserCourse_noMatchingOperationTypeRow_defaultsCreditDateToZero() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.CONTEXT_ID_CAMEL, "ctx1");
        filters.put(Constants.CONTEXT_TYPE_CAMEL, "course");
        Map<String, Object> req = new HashMap<>();
        req.put("filters", filters);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put("request", req);

        Map<String, Object> lookupRow = new HashMap<>();
        lookupRow.put(Constants.DB_COLUMN_OPERATION_TYPE, "OTHER_TYPE");

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_KARMA_POINTS_LOOK_UP), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(lookupRow));

        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_KARMA_POINTS), anyMap(), eq(null)))
                .thenReturn(Collections.emptyList());

        Map<String, Object> result = service.fetchKarmaPointsUserCourse("user1", requestBody);

        Map<String, Object> kpResult = (Map<String, Object>) result.get(Constants.KARMA_POINTS_LIST);
        assertTrue(kpResult.isEmpty());
    }

    // ---------- claimKarmaPoints ----------
    // KPI 2.2: ACBP_CLAIM karma event published to the karma points unified topic for
    // karma-points-processor-v2 (ACBPClaimHandler).

    private ClaimKarmaPointsRequest claimRequest(String userId, String courseId) {
        ClaimKarmaPointsRequest request = new ClaimKarmaPointsRequest();
        request.setUserId(userId);
        request.setCourseId(courseId);
        return request;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> captureEvent(String key) {
        ArgumentCaptor<Object> eventCaptor = ArgumentCaptor.forClass(Object.class);
        verify(kafkaProducer, times(1)).pushWithKey(eq(UNIFIED_TOPIC), eventCaptor.capture(), eq(key));
        return (Map<String, Object>) eventCaptor.getValue();
    }

    private Map<String, Object> event() {
        return captureEvent(USER_ID);
    }

    @Test
    @SuppressWarnings("unchecked")
    void claimKarmaPoints_publishesAcbpClaimEventToUnifiedTopicKeyedByUserId() {
        service.claimKarmaPoints(claimRequest(USER_ID, COURSE_ID));

        Map<String, Object> event = captureEvent(USER_ID);
        assertEquals(Constants.EVENT_TYPE_ACBP_CLAIM, event.get(Constants.EVENT_TYPE));
        assertEquals(2, event.get(Constants.KAFKA_EVENT_VERSION_KEY));
        assertEquals(3, event.size());

        Map<String, Object> data = (Map<String, Object>) event.get(Constants.DATA);
        assertEquals(1, data.size());
        Map<String, Object> edata = (Map<String, Object>) data.get(Constants.EDATA);
        assertEquals(USER_ID, edata.get(Constants.USER_ID));
        assertEquals(COURSE_ID, edata.get(Constants.COURSE_ID));
        assertEquals(2, edata.size());
    }

    @Test
    void claimKarmaPoints_noLongerPublishesToOldClaimTopic() {
        service.claimKarmaPoints(claimRequest(USER_ID, COURSE_ID));

        verify(kafkaProducer, never()).push(anyString(), any());
        verify(kafkaProducer, never()).pushWithKey(eq(OLD_CLAIM_TOPIC), any(), anyString());
        assertFalse(event().containsKey("edata"), "edata must be nested under data, not at the top level");
    }

    @Test
    void claimKarmaPoints_usesConfiguredEnvelopeVersion() {
        when(serverProperties.getKafkaEventEnvelopeVersion()).thenReturn(3);

        service.claimKarmaPoints(claimRequest(USER_ID, COURSE_ID));

        assertEquals(3, captureEvent(USER_ID).get(Constants.KAFKA_EVENT_VERSION_KEY));
    }

    @Test
    @SuppressWarnings("unchecked")
    void claimKarmaPoints_nullCourseIdIsPassedThroughForTheJobToValidate() {
        service.claimKarmaPoints(claimRequest(USER_ID, null));

        Map<String, Object> data = (Map<String, Object>) captureEvent(USER_ID).get(Constants.DATA);
        Map<String, Object> edata = (Map<String, Object>) data.get(Constants.EDATA);
        assertNull(edata.get(Constants.COURSE_ID));
    }

    @Test
    void claimKarmaPoints_producerFailureIsPropagatedToCaller() {
        doThrow(new RuntimeException("kafka down")).when(kafkaProducer).pushWithKey(anyString(), any(), anyString());

        ClaimKarmaPointsRequest request = claimRequest(USER_ID, COURSE_ID);
        assertThrows(RuntimeException.class, () -> service.claimKarmaPoints(request));
    }

    @Test
    void acbpClaimEventTypeMatchesKarmaPointsV2Job() {
        assertEquals("ACBP_CLAIM", Constants.EVENT_TYPE_ACBP_CLAIM);
        assertEquals("edata", Constants.EDATA);
        assertEquals("data", Constants.DATA);
        assertEquals("eventType", Constants.EVENT_TYPE);
        assertEquals("version", Constants.KAFKA_EVENT_VERSION_KEY);
    }

    // ---------- userTotalKarmaPoints ----------

    @Test
    void userTotalKarmaPoints_withRecords_returnsFirstRecord() {
        Map<String, Object> row = new HashMap<>();
        row.put("total", 500);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_KARMA_POINTS_SUMMARY), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(row));

        Map<String, Object> result = service.userTotalKarmaPoints("user1");

        Map<String, Object> kpResult = (Map<String, Object>) result.get(Constants.KARMA_POINTS_LIST);
        assertEquals(500, kpResult.get("total"));
    }

    @Test
    void userTotalKarmaPoints_emptyRecords_returnsEmptyMap() {
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_KARMA_POINTS_SUMMARY), anyMap(), eq(null)))
                .thenReturn(Collections.emptyList());

        Map<String, Object> result = service.userTotalKarmaPoints("user1");

        Map<String, Object> kpResult = (Map<String, Object>) result.get(Constants.KARMA_POINTS_LIST);
        assertTrue(kpResult.isEmpty());
    }

    // ---------- fetchLimitDate ----------

    @Test
    void fetchLimitDate_returnsParsedDate() {
        Date date = service.fetchLimitDate();
        assertNotNull(date);
    }
}
