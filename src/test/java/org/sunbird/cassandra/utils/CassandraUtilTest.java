package org.sunbird.cassandra.utils;

import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CassandraUtilTest {

    // ---------- getPreparedStatement ----------

    @Test
    void getPreparedStatement_singleColumn_buildsCorrectInsertQuery() {
        Map<String, Object> map = new HashMap<>();
        map.put("id", "value1");

        String query = CassandraUtil.getPreparedStatement("sunbird", "work_order", map);

        assertEquals("INSERT INTO sunbird.work_order(id) VALUES (?);", query);
    }

    @Test
    void getPreparedStatement_multipleColumns_buildsCorrectPlaceholders() {
        Map<String, Object> map = new HashMap<>();
        map.put("id", "value1");
        map.put("name", "value2");

        String query = CassandraUtil.getPreparedStatement("sunbird", "work_order", map);

        assertTrue(query.startsWith("INSERT INTO sunbird.work_order("));
        assertTrue(query.endsWith(") VALUES (?,?);"));
        // Column names should appear exactly once each, in some order, comma separated.
        String columnsPart = query.substring(query.indexOf('(') + 1, query.indexOf(')'));
        List<String> columns = Arrays.asList(columnsPart.split(","));
        assertEquals(2, columns.size());
        assertTrue(columns.contains("id"));
        assertTrue(columns.contains("name"));
    }

    @Test
    void getPreparedStatement_emptyMap_buildsQueryWithNoColumns() {
        Map<String, Object> map = new HashMap<>();

        String query = CassandraUtil.getPreparedStatement("sunbird", "work_order", map);

        assertEquals("INSERT INTO sunbird.work_order() VALUES ();", query);
    }

    // ---------- createResponse(ResultSet) ----------

    private ColumnDefinitions.Definition mockDefinition(String name) {
        ColumnDefinitions.Definition definition = mock(ColumnDefinitions.Definition.class);
        when(definition.getName()).thenReturn(name);
        return definition;
    }

    @Test
    void createResponse_withRows_mapsColumnsToValues() {
        ResultSet resultSet = mock(ResultSet.class);
        ColumnDefinitions columnDefinitions = mock(ColumnDefinitions.class);
        when(resultSet.getColumnDefinitions()).thenReturn(columnDefinitions);

        ColumnDefinitions.Definition idDefinition = mockDefinition("id");
        ColumnDefinitions.Definition nameDefinition = mockDefinition("name");
        when(columnDefinitions.asList()).thenReturn(Arrays.asList(idDefinition, nameDefinition));

        Row row1 = mock(Row.class);
        when(row1.getObject("id")).thenReturn("row1-id");
        when(row1.getObject("name")).thenReturn("row1-name");

        Row row2 = mock(Row.class);
        when(row2.getObject("id")).thenReturn("row2-id");
        when(row2.getObject("name")).thenReturn("row2-name");

        Iterator<Row> rowIterator = Arrays.asList(row1, row2).iterator();
        when(resultSet.iterator()).thenReturn(rowIterator);

        List<Map<String, Object>> response = CassandraUtil.createResponse(resultSet);

        assertEquals(2, response.size());
        assertEquals("row1-id", response.get(0).get("id"));
        assertEquals("row1-name", response.get(0).get("name"));
        assertEquals("row2-id", response.get(1).get("id"));
        assertEquals("row2-name", response.get(1).get("name"));
    }

    @Test
    void createResponse_noRows_returnsEmptyList() {
        ResultSet resultSet = mock(ResultSet.class);
        ColumnDefinitions columnDefinitions = mock(ColumnDefinitions.class);
        when(resultSet.getColumnDefinitions()).thenReturn(columnDefinitions);
        ColumnDefinitions.Definition idDefinition = mockDefinition("id");
        when(columnDefinitions.asList()).thenReturn(Arrays.asList(idDefinition));
        when(resultSet.iterator()).thenReturn(java.util.Collections.<Row>emptyList().iterator());

        List<Map<String, Object>> response = CassandraUtil.createResponse(resultSet);

        assertTrue(response.isEmpty());
    }

    // ---------- createResponse(ResultSet, key) ----------

    @Test
    void createResponseWithKey_mapsRowsKeyedByGivenColumn() {
        ResultSet resultSet = mock(ResultSet.class);
        ColumnDefinitions columnDefinitions = mock(ColumnDefinitions.class);
        when(resultSet.getColumnDefinitions()).thenReturn(columnDefinitions);

        ColumnDefinitions.Definition idDefinition = mockDefinition("id");
        ColumnDefinitions.Definition nameDefinition = mockDefinition("name");
        when(columnDefinitions.asList()).thenReturn(Arrays.asList(idDefinition, nameDefinition));

        Row row1 = mock(Row.class);
        when(row1.getObject("id")).thenReturn("key1");
        when(row1.getObject("name")).thenReturn("Alice");

        Iterator<Row> rowIterator = Arrays.asList(row1).iterator();
        when(resultSet.iterator()).thenReturn(rowIterator);

        Map<String, Object> response = CassandraUtil.createResponse(resultSet, "id");

        assertEquals(1, response.size());
        Map<String, Object> rowMap = (Map<String, Object>) response.get("key1");
        assertEquals("key1", rowMap.get("id"));
        assertEquals("Alice", rowMap.get("name"));
    }

    // ---------- fetchColumnsMapping ----------

    @Test
    void fetchColumnsMapping_returnsNameToNameMappingWhenNoPropertyOverride() {
        ResultSet resultSet = mock(ResultSet.class);
        ColumnDefinitions columnDefinitions = mock(ColumnDefinitions.class);
        when(resultSet.getColumnDefinitions()).thenReturn(columnDefinitions);
        ColumnDefinitions.Definition definition = mockDefinition("unmapped_column_xyz");
        when(columnDefinitions.asList()).thenReturn(Arrays.asList(definition));

        Map<String, String> mapping = CassandraUtil.fetchColumnsMapping(resultSet);

        assertEquals(1, mapping.size());
        assertEquals("unmapped_column_xyz", mapping.get("unmapped_column_xyz"));
    }
}
