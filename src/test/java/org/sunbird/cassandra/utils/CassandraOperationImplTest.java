package org.sunbird.cassandra.utils;

import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.ExecutionInfo;
import com.datastax.driver.core.PagingState;
import com.datastax.driver.core.PreparedId;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.Statement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.helper.cassandra.CassandraConnectionManager;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CassandraOperationImplTest {

    @Mock private CassandraConnectionManager connectionManager;
    @Mock private Session session;

    private CassandraOperationImpl cassandraOperation;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        cassandraOperation = new CassandraOperationImpl();
        Field field = CassandraOperationImpl.class.getDeclaredField("connectionManager");
        field.setAccessible(true);
        field.set(cassandraOperation, connectionManager);
        when(connectionManager.getSession(anyString())).thenReturn(session);
    }

    // ---------- helpers ----------

    private ResultSet mockResultSet(int rowCount) {
        ResultSet resultSet = mock(ResultSet.class);
        ColumnDefinitions columnDefinitions = mock(ColumnDefinitions.class);
        when(columnDefinitions.asList()).thenAnswer(inv -> new ArrayList<ColumnDefinitions.Definition>());
        when(resultSet.getColumnDefinitions()).thenReturn(columnDefinitions);
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < rowCount; i++) {
            rows.add(mock(Row.class));
        }
        when(resultSet.iterator()).thenAnswer(inv -> rows.iterator());
        return resultSet;
    }

    private ResultSet mockResultSetWithSingleColumn(String columnName, Object value) {
        ResultSet resultSet = mock(ResultSet.class);
        ColumnDefinitions.Definition definition = mock(ColumnDefinitions.Definition.class);
        when(definition.getName()).thenReturn(columnName);
        ColumnDefinitions columnDefinitions = mock(ColumnDefinitions.class);
        when(columnDefinitions.asList()).thenAnswer(inv -> Collections.singletonList(definition));
        when(resultSet.getColumnDefinitions()).thenReturn(columnDefinitions);
        Row row = mock(Row.class);
        when(row.getObject(columnName)).thenReturn(value);
        when(resultSet.iterator()).thenAnswer(inv -> Collections.singletonList(row).iterator());
        return resultSet;
    }

    /**
     * Builds a PreparedStatement mock that allows a real (non-mocked) BoundStatement to be
     * constructed and bound with zero values. The real driver's BoundStatement/DataWrapper
     * constructor dereferences statement.getPreparedId().protocolVersion internally, so a bare
     * Mockito mock (whose getPreparedId() returns null) triggers an NPE. A real PreparedId is
     * built via reflection (its constructor is package-private to com.datastax.driver.core).
     */
    private PreparedStatement mockPreparedStatementForEmptyBind() throws Exception {
        PreparedStatement preparedStatement = mock(PreparedStatement.class);
        ColumnDefinitions columnDefinitions = mock(ColumnDefinitions.class);
        when(columnDefinitions.size()).thenReturn(0);
        when(preparedStatement.getVariables()).thenReturn(columnDefinitions);

        Class<?> preparedIdClass = Class.forName("com.datastax.driver.core.PreparedId");
        Class<?> metadataClass = Class.forName("com.datastax.driver.core.PreparedId$PreparedMetadata");
        Constructor<?> metaCtor = metadataClass.getDeclaredConstructor(
                Class.forName("com.datastax.driver.core.MD5Digest"), ColumnDefinitions.class);
        metaCtor.setAccessible(true);
        Object metadata = metaCtor.newInstance(null, columnDefinitions);

        Constructor<?> idCtor = preparedIdClass.getDeclaredConstructor(
                metadataClass, metadataClass, int[].class, ProtocolVersion.class);
        idCtor.setAccessible(true);
        Object preparedId = idCtor.newInstance(metadata, metadata, null, ProtocolVersion.V4);

        when(preparedStatement.getPreparedId()).thenReturn((PreparedId) preparedId);
        return preparedStatement;
    }

    // ---------- insertRecord ----------

    @Test
    void insertRecord_success() throws Exception {
        PreparedStatement __ps = mockPreparedStatementForEmptyBind();
        when(session.prepare(anyString())).thenReturn(__ps);
        when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

        SBApiResponse response = cassandraOperation.insertRecord("ks", "tbl", new HashMap<>());

        assertEquals(Constants.SUCCESS, response.get(Constants.RESPONSE));
    }

    @Test
    void insertRecord_exceptionReturnsFailed() {
        when(session.prepare(anyString())).thenThrow(new RuntimeException("prepare failed"));

        SBApiResponse response = cassandraOperation.insertRecord("ks", "tbl", new HashMap<>());

        assertEquals(Constants.FAILED, response.get(Constants.RESPONSE));
        assertTrue(((String) response.get(Constants.ERROR_MESSAGE)).contains("prepare failed"));
    }

    // ---------- insertBulkRecord ----------

    @Test
    void insertBulkRecord_success() throws Exception {
        PreparedStatement __ps = mockPreparedStatementForEmptyBind();
        when(session.prepare(anyString())).thenReturn(__ps);
        when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

        List<Map<String, Object>> request = Collections.singletonList(new HashMap<>());
        SBApiResponse response = cassandraOperation.insertBulkRecord("ks", "tbl", request);

        assertEquals(Constants.SUCCESS, response.get(Constants.RESPONSE));
    }

    @Test
    void insertBulkRecord_exceptionLeavesResponseEmpty() {
        when(session.prepare(anyString())).thenThrow(new RuntimeException("prepare failed"));

        List<Map<String, Object>> request = Collections.singletonList(new HashMap<>());
        SBApiResponse response = cassandraOperation.insertBulkRecord("ks", "tbl", request);

        assertNull(response.get(Constants.RESPONSE));
    }

    // ---------- insertRecordWithTTL ----------

    @Test
    void insertRecordWithTTL_success() {
        when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
        Map<String, Object> request = new HashMap<>();
        request.put("col1", "val1");

        SBApiResponse response = cassandraOperation.insertRecordWithTTL("ks", "tbl", request, 60);

        assertEquals(Constants.SUCCESS, response.get(Constants.RESPONSE));
    }

    @Test
    void insertRecordWithTTL_exceptionReturnsFailed() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("insert failed"));
        Map<String, Object> request = new HashMap<>();
        request.put("col1", "val1");

        SBApiResponse response = cassandraOperation.insertRecordWithTTL("ks", "tbl", request, 60);

        assertEquals(Constants.FAILED, response.get(Constants.RESPONSE));
    }

    // ---------- getRecordsByProperties (List) ----------

    @Test
    void getRecordsByProperties_list_success() {
        ResultSet __rs = mockResultSet(2);
        when(session.execute(any(Statement.class))).thenReturn(__rs);
        Map<String, Object> propertyMap = new HashMap<>();
        propertyMap.put("col1", "val1");
        propertyMap.put("col2", Arrays.asList("a", "b"));

        List<Map<String, Object>> result = cassandraOperation.getRecordsByProperties("ks", "tbl", propertyMap, Arrays.asList("col1"));

        assertEquals(2, result.size());
    }

    @Test
    void getRecordsByProperties_list_exceptionReturnsEmptyList() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("query failed"));

        List<Map<String, Object>> result = cassandraOperation.getRecordsByProperties("ks", "tbl", new HashMap<>(), null);

        assertTrue(result.isEmpty());
    }

    // ---------- getRecordsByProperties (Map, key) ----------

    @Test
    void getRecordsByProperties_mapWithKey_success() {
        ResultSet __rs = mockResultSet(1);
        when(session.execute(any(Statement.class))).thenReturn(__rs);

        Map<String, Object> result = cassandraOperation.getRecordsByProperties("ks", "tbl", new HashMap<>(), Arrays.asList("col1"), "id");

        assertEquals(1, result.size());
    }

    @Test
    void getRecordsByProperties_mapWithKey_exceptionReturnsEmptyMap() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("query failed"));

        Map<String, Object> result = cassandraOperation.getRecordsByProperties("ks", "tbl", new HashMap<>(), null, "id");

        assertTrue(result.isEmpty());
    }

    // ---------- searchByWhereClause ----------

    @Test
    void searchByWhereClause_withFields_success() {
        ResultSet __rs = mockResultSet(1);
        when(session.execute(any(Statement.class))).thenReturn(__rs);

        List<Map<String, Object>> result = cassandraOperation.searchByWhereClause("ks", "tbl", Arrays.asList("col1"), new Date());

        assertEquals(1, result.size());
    }

    @Test
    void searchByWhereClause_withoutFields_success() {
        ResultSet __rs = mockResultSet(0);
        when(session.execute(any(Statement.class))).thenReturn(__rs);

        List<Map<String, Object>> result = cassandraOperation.searchByWhereClause("ks", "tbl", null, new Date());

        assertTrue(result.isEmpty());
    }

    @Test
    void searchByWhereClause_exceptionPropagates() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("query failed"));

        assertThrows(RuntimeException.class, () -> cassandraOperation.searchByWhereClause("ks", "tbl", null, new Date()));
    }

    // ---------- getRecordsByPropertiesWithPagination ----------

    @Test
    void getRecordsByPropertiesWithPagination_success_withUpdatedOn() {
        ResultSet __rs = mockResultSet(1);
        when(session.execute(any(Statement.class))).thenReturn(__rs);
        Map<String, Object> propertyMap = new HashMap<>();
        propertyMap.put("col1", "val1");

        Map<String, Object> result = cassandraOperation.getRecordsByPropertiesWithPagination(
                "ks", "tbl", propertyMap, Arrays.asList("col1"), 10, UUID.randomUUID().toString(), "id", true);

        assertEquals(1, result.size());
    }

    @Test
    void getRecordsByPropertiesWithPagination_success_noUpdatedOn_noAllowFiltering() {
        ResultSet __rs = mockResultSet(1);
        when(session.execute(any(Statement.class))).thenReturn(__rs);

        Map<String, Object> result = cassandraOperation.getRecordsByPropertiesWithPagination(
                "ks", "tbl", new HashMap<>(), null, 10, "", "id", false);

        assertEquals(1, result.size());
    }

    @Test
    void getRecordsByPropertiesWithPagination_exceptionReturnsEmptyMap() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("query failed"));

        Map<String, Object> result = cassandraOperation.getRecordsByPropertiesWithPagination(
                "ks", "tbl", new HashMap<>(), null, 10, "", "id", true);

        assertTrue(result.isEmpty());
    }

    // ---------- deleteRecord ----------

    @Test
    void deleteRecord_success() {
        when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
        Map<String, Object> compositeKey = new HashMap<>();
        compositeKey.put("id", "1");

        cassandraOperation.deleteRecord("ks", "tbl", compositeKey);

        verify(session).execute(any(Statement.class));
    }

    @Test
    void deleteRecord_exceptionPropagates() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("delete failed"));
        Map<String, Object> compositeKey = new HashMap<>();
        compositeKey.put("id", "1");

        assertThrows(RuntimeException.class, () -> cassandraOperation.deleteRecord("ks", "tbl", compositeKey));
    }

    // ---------- updateRecord ----------

    @Test
    void updateRecord_success() {
        when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
        Map<String, Object> updateAttributes = new HashMap<>();
        updateAttributes.put("name", "value");
        Map<String, Object> compositeKey = new HashMap<>();
        compositeKey.put("id", "1");

        Map<String, Object> response = cassandraOperation.updateRecord("ks", "tbl", updateAttributes, compositeKey);

        assertEquals(Constants.SUCCESS, response.get(Constants.RESPONSE));
    }

    @Test
    void updateRecord_exceptionPropagates() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("update failed"));
        Map<String, Object> updateAttributes = new HashMap<>();
        updateAttributes.put("name", "value");
        Map<String, Object> compositeKey = new HashMap<>();
        compositeKey.put("id", "1");

        assertThrows(RuntimeException.class, () -> cassandraOperation.updateRecord("ks", "tbl", updateAttributes, compositeKey));
    }

    // ---------- updateRecordWithTTL ----------

    @Test
    void updateRecordWithTTL_success() {
        when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
        Map<String, Object> updateAttributes = new HashMap<>();
        updateAttributes.put("name", "value");
        Map<String, Object> compositeKey = new HashMap<>();
        compositeKey.put("id", "1");

        Map<String, Object> response = cassandraOperation.updateRecordWithTTL("ks", "tbl", updateAttributes, compositeKey, 60);

        assertEquals(Constants.SUCCESS, response.get(Constants.RESPONSE));
    }

    @Test
    void updateRecordWithTTL_exceptionPropagates() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("update failed"));
        Map<String, Object> updateAttributes = new HashMap<>();
        updateAttributes.put("name", "value");
        Map<String, Object> compositeKey = new HashMap<>();
        compositeKey.put("id", "1");

        assertThrows(RuntimeException.class,
                () -> cassandraOperation.updateRecordWithTTL("ks", "tbl", updateAttributes, compositeKey, 60));
    }

    // ---------- getRecordCount ----------

    @Test
    void getRecordCount_success() {
        ResultSet resultSet = mock(ResultSet.class);
        Row row = mock(Row.class);
        when(row.getLong(0)).thenReturn(5L);
        when(resultSet.one()).thenReturn(row);
        when(session.execute(any(Statement.class))).thenReturn(resultSet);

        Long count = cassandraOperation.getRecordCount("ks", "tbl");

        assertEquals(5L, count);
    }

    @Test
    void getRecordCount_exceptionPropagates() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("count failed"));

        assertThrows(RuntimeException.class, () -> cassandraOperation.getRecordCount("ks", "tbl"));
    }

    // ---------- getAllRecords ----------

    @Test
    void getAllRecords_success() {
        ResultSet __rs = mockResultSet(2);
        when(session.execute(any(Statement.class))).thenReturn(__rs);
        Map<String, Map<String, String>> objectInfo = new HashMap<>();

        cassandraOperation.getAllRecords("ks", "tbl", Arrays.asList("col1"), "id", objectInfo);

        assertFalse(objectInfo.isEmpty());
    }

    @Test
    void getAllRecords_exceptionLeavesObjectInfoEmpty() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("fetch failed"));
        Map<String, Map<String, String>> objectInfo = new HashMap<>();

        cassandraOperation.getAllRecords("ks", "tbl", Arrays.asList("col1"), "id", objectInfo);

        assertTrue(objectInfo.isEmpty());
    }

    // ---------- getAllRecordsWithPagination ----------

    @Test
    void getAllRecordsWithPagination_success() {
        ResultSet resultSet = mockResultSet(1);
        ExecutionInfo executionInfo = mock(ExecutionInfo.class);
        when(executionInfo.getPagingState()).thenReturn(null);
        when(resultSet.getExecutionInfo()).thenReturn(executionInfo);
        when(session.execute(any(Statement.class))).thenReturn(resultSet);

        Map<String, Map<String, String>> objectInfo = new HashMap<>();
        cassandraOperation.getAllRecordsWithPagination("ks", "tbl", Arrays.asList("col1"), "id", objectInfo);

        assertFalse(objectInfo.isEmpty());
    }

    // ---------- getRecordsWithInClause ----------

    @Test
    void getRecordsWithInClause_success() {
        ResultSet __rs = mockResultSet(2);
        when(session.execute(any(Statement.class))).thenReturn(__rs);
        Map<String, Object> propertyMap = new HashMap<>();
        propertyMap.put("col1", Arrays.asList("v1", "v2"));
        List<Map<String, Object>> propertyMaps = Collections.singletonList(propertyMap);

        List<Map<String, Object>> result = cassandraOperation.getRecordsWithInClause("ks", "tbl", propertyMaps, Arrays.asList("col1"));

        assertEquals(2, result.size());
    }

    @Test
    void getRecordsWithInClause_noFields_exceptionReturnsEmptyList() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("query failed"));
        Map<String, Object> propertyMap = new HashMap<>();
        propertyMap.put("col1", "v1");
        List<Map<String, Object>> propertyMaps = Collections.singletonList(propertyMap);

        List<Map<String, Object>> result = cassandraOperation.getRecordsWithInClause("ks", "tbl", propertyMaps, null);

        assertTrue(result.isEmpty());
    }

    // ---------- getRecordsByPropertiesWithoutFiltering ----------

    @Test
    void getRecordsByPropertiesWithoutFiltering_noLimitOverload_success() {
        ResultSet __rs = mockResultSet(1);
        when(session.execute(any(Statement.class))).thenReturn(__rs);
        Map<String, Object> propertyMap = new HashMap<>();
        propertyMap.put("col1", "val1");

        List<Map<String, Object>> result = cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                "ks", "tbl", propertyMap, Arrays.asList("col1"));

        assertEquals(1, result.size());
    }

    @Test
    void getRecordsByPropertiesWithoutFiltering_withLimit_success() {
        ResultSet __rs = mockResultSet(1);
        when(session.execute(any(Statement.class))).thenReturn(__rs);
        Map<String, Object> propertyMap = new HashMap<>();
        propertyMap.put("col1", Arrays.asList("v1", "v2"));

        List<Map<String, Object>> result = cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                "ks", "tbl", propertyMap, null, 5);

        assertEquals(1, result.size());
    }

    @Test
    void getRecordsByPropertiesWithoutFiltering_exceptionReturnsEmptyList() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("query failed"));

        List<Map<String, Object>> result = cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                "ks", "tbl", new HashMap<>(), null, null);

        assertTrue(result.isEmpty());
    }

    // ---------- getRecordsByPropertiesByKey ----------

    @Test
    void getRecordsByPropertiesByKey_success() {
        ResultSet __rs = mockResultSet(1);
        when(session.execute(any(Statement.class))).thenReturn(__rs);

        Map<String, Object> result = cassandraOperation.getRecordsByPropertiesByKey(
                "ks", "tbl", new HashMap<>(), null, "id");

        assertEquals(1, result.size());
    }

    @Test
    void getRecordsByPropertiesByKey_exceptionReturnsEmptyMap() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("query failed"));

        Map<String, Object> result = cassandraOperation.getRecordsByPropertiesByKey(
                "ks", "tbl", new HashMap<>(), null, "id");

        assertTrue(result.isEmpty());
    }

    // ---------- getKarmaPointsRecordsByPropertiesWithPaginationList ----------

    @Test
    void getKarmaPointsRecordsByPropertiesWithPaginationList_success_withLimitDate() {
        ResultSet __rs = mockResultSet(1);
        when(session.execute(any(Statement.class))).thenReturn(__rs);
        Map<String, Object> propertyMap = new HashMap<>();
        propertyMap.put("col1", "val1");

        List<Map<String, Object>> result = cassandraOperation.getKarmaPointsRecordsByPropertiesWithPaginationList(
                "ks", "tbl", propertyMap, null, 10, new Date(), "id", new Date());

        assertEquals(1, result.size());
    }

    @Test
    void getKarmaPointsRecordsByPropertiesWithPaginationList_success_noLimitDate() {
        ResultSet __rs = mockResultSet(1);
        when(session.execute(any(Statement.class))).thenReturn(__rs);

        List<Map<String, Object>> result = cassandraOperation.getKarmaPointsRecordsByPropertiesWithPaginationList(
                "ks", "tbl", new HashMap<>(), null, 10, new Date(), "id", null);

        assertEquals(1, result.size());
    }

    @Test
    void getKarmaPointsRecordsByPropertiesWithPaginationList_exceptionReturnsEmptyList() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("query failed"));

        List<Map<String, Object>> result = cassandraOperation.getKarmaPointsRecordsByPropertiesWithPaginationList(
                "ks", "tbl", new HashMap<>(), null, 10, new Date(), "id", null);

        assertTrue(result.isEmpty());
    }

    // ---------- getRecordCountWithUserId ----------

    @Test
    void getRecordCountWithUserId_success() {
        ResultSet resultSet = mock(ResultSet.class);
        Row row = mock(Row.class);
        when(row.getLong(0)).thenReturn(7L);
        when(resultSet.one()).thenReturn(row);
        when(session.execute(any(Statement.class))).thenReturn(resultSet);

        Long count = cassandraOperation.getRecordCountWithUserId("ks", "tbl", "user1", new Date());

        assertEquals(7L, count);
    }

    @Test
    void getRecordCountWithUserId_exceptionPropagates() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("count failed"));

        assertThrows(RuntimeException.class,
                () -> cassandraOperation.getRecordCountWithUserId("ks", "tbl", "user1", new Date()));
    }

    // ---------- getRecordByIdentifierWithPage ----------

    @Test
    void getRecordByIdentifierWithPage_success_blankPageStringNoPagingState() {
        ResultSet resultSet = mockResultSet(2);
        when(resultSet.getAvailableWithoutFetching()).thenReturn(2);
        ExecutionInfo executionInfo = mock(ExecutionInfo.class);
        when(executionInfo.getPagingState()).thenReturn(null);
        when(resultSet.getExecutionInfo()).thenReturn(executionInfo);
        when(session.execute(any(Statement.class))).thenReturn(resultSet);

        Map<String, Object> key = new HashMap<>();
        key.put("id", Arrays.asList("1", "2"));

        Map<String, Object> response = cassandraOperation.getRecordByIdentifierWithPage(
                "ks", "tbl", key, Arrays.asList("col1"), "", 10);

        List<Map<String, Object>> responseList = (List<Map<String, Object>>) response.get(Constants.RESPONSE);
        assertEquals(2, responseList.size());
        assertFalse(response.containsKey(Constants.PAGE_ID));
    }

    @Test
    void getRecordByIdentifierWithPage_success_withPagingState() {
        ResultSet resultSet = mockResultSet(1);
        when(resultSet.getAvailableWithoutFetching()).thenReturn(1);
        ExecutionInfo executionInfo = mock(ExecutionInfo.class);
        PagingState pagingState = mock(PagingState.class);
        when(pagingState.toString()).thenReturn("encodedPageState");
        when(executionInfo.getPagingState()).thenReturn(pagingState);
        when(resultSet.getExecutionInfo()).thenReturn(executionInfo);
        when(session.execute(any(Statement.class))).thenReturn(resultSet);

        Map<String, Object> response = cassandraOperation.getRecordByIdentifierWithPage(
                "ks", "tbl", new HashMap<>(), null, "", 5);

        assertEquals("encodedPageState", response.get(Constants.PAGE_ID));
    }

    @Test
    void getRecordByIdentifierWithPage_invalidPageStringCaughtAsException() {
        Map<String, Object> response = cassandraOperation.getRecordByIdentifierWithPage(
                "ks", "tbl", new HashMap<>(), null, "not-a-valid-paging-state", 5);

        assertNull(response.get(Constants.RESPONSE));
    }

    // ---------- getCountOfRecordByIdentifier ----------

    @Test
    void getCountOfRecordByIdentifier_emptyKeyReturnsZero() {
        Long count = cassandraOperation.getCountOfRecordByIdentifier("ks", "tbl", new HashMap<>(), "fieldx");

        assertEquals(0L, count);
    }

    @Test
    void getCountOfRecordByIdentifier_success() {
        ResultSet __rs = mockResultSetWithSingleColumn("system.count(fieldx)", 9L);
        when(session.execute(any(Statement.class))).thenReturn(__rs);
        Map<String, Object> key = new HashMap<>();
        key.put("id", "1");
        key.put("tags", Arrays.asList("t1", "t2"));

        Long count = cassandraOperation.getCountOfRecordByIdentifier("ks", "tbl", key, "fieldx");

        assertEquals(9L, count);
    }

    @Test
    void getCountOfRecordByIdentifier_exceptionReturnsZero() {
        when(session.execute(any(Statement.class))).thenThrow(new RuntimeException("count failed"));
        Map<String, Object> key = new HashMap<>();
        key.put("id", "1");

        Long count = cassandraOperation.getCountOfRecordByIdentifier("ks", "tbl", key, "fieldx");

        assertEquals(0L, count);
    }
}
