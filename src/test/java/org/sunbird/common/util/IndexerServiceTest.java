package org.sunbird.common.util;

import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.action.update.UpdateResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.core.CountRequest;
import org.elasticsearch.client.core.CountResponse;
import org.elasticsearch.client.indices.GetIndexRequest;
import org.elasticsearch.client.IndicesClient;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.util.ProjectUtil.ESIndexType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class IndexerServiceTest {

    @Mock
    private RestHighLevelClient esClient;

    @Mock
    private RestHighLevelClient sbEsClient;

    @Mock
    private RestHighLevelClient userEsClient;

    private IndexerService indexerService;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        indexerService = new IndexerService();
        setField("esClient", esClient);
        setField("sbEsClient", sbEsClient);
        setField("userEsClient", userEsClient);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = IndexerService.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(indexerService, value);
    }

    // ---------- addEntity ----------

    @Test
    void addEntity_withEntityId_returnsResponseStatus() throws IOException {
        IndexResponse response = mock(IndexResponse.class);
        when(response.status()).thenReturn(RestStatus.CREATED);
        when(esClient.index(any(IndexRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(response);

        RestStatus status = indexerService.addEntity("idx", "type", "id1", new HashMap<>());

        assertEquals(RestStatus.CREATED, status);
    }

    @Test
    void addEntity_withoutEntityId_returnsResponseStatus() throws IOException {
        IndexResponse response = mock(IndexResponse.class);
        when(response.status()).thenReturn(RestStatus.CREATED);
        when(esClient.index(any(IndexRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(response);

        RestStatus status = indexerService.addEntity("idx", "type", "", new HashMap<>());

        assertEquals(RestStatus.CREATED, status);
    }

    @Test
    void addEntity_ioExceptionReturnsNull() throws IOException {
        when(esClient.index(any(IndexRequest.class), eq(RequestOptions.DEFAULT))).thenThrow(new IOException("es down"));

        RestStatus status = indexerService.addEntity("idx", "type", "id1", new HashMap<>());

        assertNull(status);
    }

    // ---------- updateEntity ----------

    @Test
    void updateEntity_success_returnsResponseStatus() throws IOException {
        UpdateResponse response = mock(UpdateResponse.class);
        when(response.status()).thenReturn(RestStatus.OK);
        when(esClient.update(any(UpdateRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(response);

        RestStatus status = indexerService.updateEntity("IDX", "type", "id1", new HashMap<>());

        assertEquals(RestStatus.OK, status);
    }

    @Test
    void updateEntity_ioExceptionReturnsNull() throws IOException {
        when(esClient.update(any(UpdateRequest.class), eq(RequestOptions.DEFAULT))).thenThrow(new IOException("es down"));

        RestStatus status = indexerService.updateEntity("idx", "type", "id1", new HashMap<>());

        assertNull(status);
    }

    // ---------- readEntity ----------

    @Test
    void readEntity_success_returnsSourceMap() throws IOException {
        GetResponse response = mock(GetResponse.class);
        Map<String, Object> source = new HashMap<>();
        source.put("key", "value");
        when(response.getSourceAsMap()).thenReturn(source);
        when(esClient.get(any(GetRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(response);

        Map<String, Object> result = indexerService.readEntity("idx", "type", "id1");

        assertEquals("value", result.get("key"));
    }

    @Test
    void readEntity_ioExceptionReturnsNull() throws IOException {
        when(esClient.get(any(GetRequest.class), eq(RequestOptions.DEFAULT))).thenThrow(new IOException("es down"));

        Map<String, Object> result = indexerService.readEntity("idx", "type", "id1");

        assertNull(result);
    }

    // ---------- getEsResult ----------

    @Test
    void getEsResult_sunbirdEs_delegatesToSbEsClient() throws IOException {
        SearchResponse response = mock(SearchResponse.class);
        when(sbEsClient.search(any(SearchRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(response);

        SearchResponse result = indexerService.getEsResult("idx", "type", new SearchSourceBuilder(), ESIndexType.SUNBIRD_ES);

        assertEquals(response, result);
    }

    @Test
    void getEsResult_userEs_delegatesToUserEsClient() throws IOException {
        SearchResponse response = mock(SearchResponse.class);
        when(userEsClient.search(any(SearchRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(response);

        SearchResponse result = indexerService.getEsResult("idx", "", new SearchSourceBuilder(), ESIndexType.USER_ES);

        assertEquals(response, result);
    }

    @Test
    void getEsResult_igotEs_delegatesToEsClient() throws IOException {
        SearchResponse response = mock(SearchResponse.class);
        when(esClient.search(any(SearchRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(response);

        SearchResponse result = indexerService.getEsResult("idx", "type", new SearchSourceBuilder(), ESIndexType.IGOT_ES);

        assertEquals(response, result);
    }

    // ---------- BulkInsert ----------

    @Test
    void bulkInsert_nonEmptyList_returnsStatus() throws IOException {
        BulkResponse response = mock(BulkResponse.class);
        when(response.status()).thenReturn(RestStatus.OK);
        when(esClient.bulk(any(BulkRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(response);

        List<IndexRequest> requests = new ArrayList<>();
        requests.add(new IndexRequest("idx"));

        RestStatus status = indexerService.BulkInsert(requests);

        assertEquals(RestStatus.OK, status);
    }

    @Test
    void bulkInsert_emptyList_returnsNull() {
        RestStatus status = indexerService.BulkInsert(Collections.emptyList());
        assertNull(status);
    }

    @Test
    void bulkInsert_ioExceptionReturnsNull() throws IOException {
        when(esClient.bulk(any(BulkRequest.class), eq(RequestOptions.DEFAULT))).thenThrow(new IOException("es down"));

        List<IndexRequest> requests = new ArrayList<>();
        requests.add(new IndexRequest("idx"));

        RestStatus status = indexerService.BulkInsert(requests);

        assertNull(status);
    }

    // ---------- getDocumentCount(index, SearchSourceBuilder) ----------

    @Test
    void getDocumentCount_withSearchSourceBuilder_returnsCount() throws IOException {
        CountResponse countResponse = mock(CountResponse.class);
        when(countResponse.getCount()).thenReturn(42L);
        when(esClient.count(any(CountRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(countResponse);

        long count = indexerService.getDocumentCount("idx", new SearchSourceBuilder());

        assertEquals(42L, count);
    }

    @Test
    void getDocumentCount_withSearchSourceBuilder_exceptionReturnsZero() throws IOException {
        when(esClient.count(any(CountRequest.class), eq(RequestOptions.DEFAULT))).thenThrow(new IOException("es down"));

        long count = indexerService.getDocumentCount("idx", new SearchSourceBuilder());

        assertEquals(0L, count);
    }

    // ---------- getDocumentCount(index, ESIndexType) ----------

    @Test
    void getDocumentCount_sunbirdEs_returnsCount() throws IOException {
        CountResponse countResponse = countResponseWith(10L);
        when(sbEsClient.count(any(CountRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(countResponse);

        long count = indexerService.getDocumentCount("idx", ESIndexType.SUNBIRD_ES);

        assertEquals(10L, count);
    }

    @Test
    void getDocumentCount_userEs_returnsCount() throws IOException {
        CountResponse countResponse = countResponseWith(20L);
        when(userEsClient.count(any(CountRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(countResponse);

        long count = indexerService.getDocumentCount("idx", ESIndexType.USER_ES);

        assertEquals(20L, count);
    }

    @Test
    void getDocumentCount_igotEs_returnsCount() throws IOException {
        CountResponse countResponse = countResponseWith(30L);
        when(esClient.count(any(CountRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(countResponse);

        long count = indexerService.getDocumentCount("idx", ESIndexType.IGOT_ES);

        assertEquals(30L, count);
    }

    @Test
    void getDocumentCount_byEsType_exceptionReturnsZero() throws IOException {
        when(sbEsClient.count(any(CountRequest.class), eq(RequestOptions.DEFAULT))).thenThrow(new IOException("es down"));

        long count = indexerService.getDocumentCount("idx", ESIndexType.SUNBIRD_ES);

        assertEquals(0L, count);
    }

    private CountResponse countResponseWith(long count) {
        CountResponse response = mock(CountResponse.class);
        when(response.getCount()).thenReturn(count);
        return response;
    }

    // ---------- isIndexPresent ----------

    @Test
    void isIndexPresent_true() throws IOException {
        IndicesClient indicesClient = mock(IndicesClient.class);
        when(esClient.indices()).thenReturn(indicesClient);
        when(indicesClient.exists(any(GetIndexRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(true);

        assertTrue(indexerService.isIndexPresent("idx"));
    }

    @Test
    void isIndexPresent_ioExceptionReturnsFalse() throws IOException {
        IndicesClient indicesClient = mock(IndicesClient.class);
        when(esClient.indices()).thenReturn(indicesClient);
        when(indicesClient.exists(any(GetIndexRequest.class), eq(RequestOptions.DEFAULT))).thenThrow(new IOException("es down"));

        assertFalse(indexerService.isIndexPresent("idx"));
    }
}
