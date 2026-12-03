package org.sunbird.karmapoints.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.karmapoints.model.ClaimKarmaPointsRequest;
import org.sunbird.karmapoints.model.KarmaPointsRequest;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KarmaPointsServiceImplTest {

    @Mock
    private CassandraOperation cassandraOperation;

    @Mock
    private CbExtServerProperties serverProperties;

    @Mock
    private Producer kafkaProducer;

    private KarmaPointsServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new KarmaPointsServiceImpl();
        setField("cassandraOperation", cassandraOperation);
        setField("serverProperties", serverProperties);
        setField("kafkaProducer", kafkaProducer);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = KarmaPointsServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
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

    @Test
    void claimKarmaPoints_pushesEdataToConfiguredTopic() {
        when(serverProperties.getClaimKarmaPointsTopic()).thenReturn("claim-topic");
        ClaimKarmaPointsRequest request = new ClaimKarmaPointsRequest();
        request.setUserId("user1");
        request.setCourseId("course1");

        service.claimKarmaPoints(request);

        verify(kafkaProducer).push(eq("claim-topic"), anyMap());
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
