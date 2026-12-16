package org.sunbird.migrate.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.migrate.exception.OrgHierarchyServiceException;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrgHierarchyServiceClientTest {

    private static final String ORG_ID = "org-root-1";
    private static final String SERVICE_URL = "http://localhost:8888";
    private static final String COMPLETE_PATH = "/org/v2/hierarchy";
    private static final String ACCESS_TOKEN = "test-access-token";
    private static final String CACHE_KEY = Constants.MASTER_ORG_HIERARCHY_DATA_CACHE_KEY_PREFIX + ORG_ID;

    private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    private RedisCacheMgr redisCacheMgr;
    private ObjectMapper mapper;
    private OrgHierarchyServiceClient client;

    @BeforeEach
    void setUp() {
        outboundRequestHandlerService = mock(OutboundRequestHandlerServiceImpl.class);
        redisCacheMgr = mock(RedisCacheMgr.class);
        mapper = new ObjectMapper();
        CbExtServerProperties serverConfig = mock(CbExtServerProperties.class);
        when(serverConfig.getOrgHierarchyServiceUrl()).thenReturn(SERVICE_URL);
        when(serverConfig.getOrgHierarchyServiceCompletePath()).thenReturn(COMPLETE_PATH);
        client = new OrgHierarchyServiceClient(outboundRequestHandlerService, serverConfig, redisCacheMgr, mapper);
    }

    private Map<String, Object> orgNode(String id, String name, List<Map<String, Object>> associations) {
        Map<String, Object> node = new HashMap<>();
        node.put(Constants.ID, id);
        node.put(Constants.NAME, name);
        if (associations != null) {
            node.put(Constants.ASSOCIATIONS, associations);
        }
        return node;
    }

    private Map<String, Object> apiResponse(Map<String, Object> result) {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESPONSE_CODE, Constants.OK);
        response.put(Constants.RESULT, result);
        return response;
    }

    private String asJson(Map<String, Object> value) throws Exception {
        return mapper.writeValueAsString(value);
    }

    @Test
    void fetchMasterData_cacheHit_returnsCachedDataWithoutCallingApiOrWritingAnything() throws Exception {
        Map<String, Object> child = orgNode("org-child-1", "Child Org", null);
        Map<String, Object> cachedRoot = orgNode(ORG_ID, "Root Org", Collections.singletonList(child));
        when(redisCacheMgr.getCache(CACHE_KEY)).thenReturn(asJson(cachedRoot));

        List<Map<String, String>> result = client.fetchMasterData(ORG_ID, ACCESS_TOKEN);

        assertEquals(2, result.size());
        assertEquals(ORG_ID, result.get(0).get(Constants.ID));
        assertEquals("org-child-1", result.get(1).get(Constants.ID));
        assertEquals("Child Org", result.get(1).get(Constants.CHANNEL));
        verify(outboundRequestHandlerService, never()).fetchUsingGetWithHeaders(anyString(), anyMap());
        verify(redisCacheMgr, never()).putCache(anyString(), any(), anyInt());
    }

    @Test
    void fetchMasterData_cacheMiss_callsApiFlattensNestedTreeAndNeverWritesTheCache() {
        when(redisCacheMgr.getCache(CACHE_KEY)).thenReturn(null);
        Map<String, Object> child = orgNode("org-child-1", "Child Org", null);
        Map<String, Object> root = orgNode(ORG_ID, "Root Org", Collections.singletonList(child));
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(apiResponse(root));

        List<Map<String, String>> result = client.fetchMasterData(ORG_ID, ACCESS_TOKEN);

        assertEquals(2, result.size());
        assertEquals(ORG_ID, result.get(0).get(Constants.ID));
        assertEquals("org-child-1", result.get(1).get(Constants.ID));
        assertEquals("Child Org", result.get(1).get(Constants.CHANNEL));
        // cb-org-hierarchy-service's own /complete owns writing this cache - this client only ever reads it
        verify(redisCacheMgr, never()).putCache(anyString(), any(), anyInt());
    }

    @Test
    @SuppressWarnings("unchecked")
    void fetchMasterData_requestsCompleteEndpointWithLevelRequiredFalseParamAndAuthHeader() {
        when(redisCacheMgr.getCache(CACHE_KEY)).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(apiResponse(orgNode(ORG_ID, "Root Org", null)));

        client.fetchMasterData(ORG_ID, ACCESS_TOKEN);

        ArgumentCaptor<String> urlCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Map<String, String>> headersCaptor = ArgumentCaptor.forClass(Map.class);
        verify(outboundRequestHandlerService).fetchUsingGetWithHeaders(urlCaptor.capture(), headersCaptor.capture());

        assertEquals(SERVICE_URL + COMPLETE_PATH + "/" + ORG_ID + "/" + Constants.COMPLETE
                + "?" + Constants.LEVEL_REQUIRED + "=false", urlCaptor.getValue());
        assertEquals(ACCESS_TOKEN, headersCaptor.getValue().get(Constants.X_AUTH_TOKEN));
    }

    @Test
    void fetchMasterData_nonOkResponseCode_returnsEmptyListAndNeverWritesTheCache() {
        when(redisCacheMgr.getCache(CACHE_KEY)).thenReturn(null);
        Map<String, Object> failedResponse = new HashMap<>();
        failedResponse.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(failedResponse);

        List<Map<String, String>> result = client.fetchMasterData(ORG_ID, ACCESS_TOKEN);

        assertTrue(result.isEmpty());
        verify(redisCacheMgr, never()).putCache(anyString(), any(), anyInt());
    }

    @Test
    void fetchMasterData_emptyApiResponse_returnsEmptyListAndNeverWritesTheCache() {
        when(redisCacheMgr.getCache(CACHE_KEY)).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(null);

        List<Map<String, String>> result = client.fetchMasterData(ORG_ID, ACCESS_TOKEN);

        assertTrue(result.isEmpty());
        verify(redisCacheMgr, never()).putCache(anyString(), any(), anyInt());
    }

    @Test
    void fetchMasterData_resultNodeWithoutId_producesEmptyListAndNeverWritesTheCache() {
        when(redisCacheMgr.getCache(CACHE_KEY)).thenReturn(null);
        Map<String, Object> nodeWithoutId = new HashMap<>();
        nodeWithoutId.put(Constants.NAME, "No Id Org");
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(apiResponse(nodeWithoutId));

        List<Map<String, String>> result = client.fetchMasterData(ORG_ID, ACCESS_TOKEN);

        assertTrue(result.isEmpty());
        verify(redisCacheMgr, never()).putCache(anyString(), any(), anyInt());
    }

    @Test
    void fetchMasterData_cachedNullStringOrEmptyObject_treatedAsCacheMiss() {
        when(redisCacheMgr.getCache(CACHE_KEY)).thenReturn(Constants.NULL_STRING, Constants.EMPTY_JSON_OBJECT);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(apiResponse(orgNode(ORG_ID, "Root Org", null)));

        client.fetchMasterData(ORG_ID, ACCESS_TOKEN);
        client.fetchMasterData(ORG_ID, ACCESS_TOKEN);

        verify(outboundRequestHandlerService, times(2)).fetchUsingGetWithHeaders(anyString(), anyMap());
    }

    @Test
    void fetchMasterData_emptyResultNode_producesEmptyListWithoutError() {
        when(redisCacheMgr.getCache(CACHE_KEY)).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(apiResponse(new HashMap<>()));

        List<Map<String, String>> result = client.fetchMasterData(ORG_ID, ACCESS_TOKEN);

        assertTrue(result.isEmpty());
    }

    @Test
    void fetchMasterData_flattenedEntries_carryParentIdForSubtreeFiltering() throws Exception {
        Map<String, Object> grandchild = orgNode("org-grandchild-1", "Grandchild Org", null);
        Map<String, Object> child = orgNode("org-child-1", "Child Org", Collections.singletonList(grandchild));
        Map<String, Object> root = orgNode(ORG_ID, "Root Org", Collections.singletonList(child));
        when(redisCacheMgr.getCache(CACHE_KEY)).thenReturn(asJson(root));

        List<Map<String, String>> result = client.fetchMasterData(ORG_ID, ACCESS_TOKEN);

        assertNull(result.get(0).get(Constants.PARENT_ID));
        assertEquals(ORG_ID, result.get(1).get(Constants.PARENT_ID));
        assertEquals("org-child-1", result.get(2).get(Constants.PARENT_ID));
    }

    @Test
    void filterSubtree_orgPresentWithDescendants_returnsOnlyThatSubtree() {
        List<Map<String, String>> masterData = flatEntries(
                entry(ORG_ID, null),
                entry("org-child-1", ORG_ID),
                entry("org-grandchild-1", "org-child-1"),
                entry("org-child-2", ORG_ID));

        List<Map<String, String>> result = client.filterSubtree(masterData, "org-child-1");

        assertEquals(2, result.size());
        assertTrue(result.stream().anyMatch(e -> "org-child-1".equals(e.get(Constants.ID))));
        assertTrue(result.stream().anyMatch(e -> "org-grandchild-1".equals(e.get(Constants.ID))));
    }

    @Test
    void filterSubtree_rootOrgId_returnsEntireTree() {
        List<Map<String, String>> masterData = flatEntries(
                entry(ORG_ID, null),
                entry("org-child-1", ORG_ID),
                entry("org-grandchild-1", "org-child-1"),
                entry("org-child-2", ORG_ID));

        List<Map<String, String>> result = client.filterSubtree(masterData, ORG_ID);

        assertEquals(masterData.size(), result.size());
    }

    @Test
    void filterSubtree_orgNotPresentInMasterData_returnsEmptyList() {
        List<Map<String, String>> masterData = flatEntries(entry(ORG_ID, null), entry("org-child-1", ORG_ID));

        List<Map<String, String>> result = client.filterSubtree(masterData, "unknown-org");

        assertTrue(result.isEmpty());
    }

    @Test
    void filterSubtree_emptyMasterDataOrBlankOrgId_returnsEmptyList() {
        assertTrue(client.filterSubtree(Collections.emptyList(), ORG_ID).isEmpty());
        assertTrue(client.filterSubtree(flatEntries(entry(ORG_ID, null)), "").isEmpty());
    }

    private Map<String, String> entry(String id, String parentId) {
        Map<String, String> entry = new HashMap<>();
        entry.put(Constants.ID, id);
        entry.put(Constants.PARENT_ID, parentId);
        return entry;
    }

    private List<Map<String, String>> flatEntries(Map<String, String>... entries) {
        return Arrays.asList(entries);
    }

    @Test
    void fetchMasterData_corruptedCachedJson_throwsOrgHierarchyServiceException() {
        when(redisCacheMgr.getCache(CACHE_KEY)).thenReturn("not-valid-json");

        OrgHierarchyServiceException exception = assertThrows(OrgHierarchyServiceException.class,
                () -> client.fetchMasterData(ORG_ID, ACCESS_TOKEN));

        assertTrue(exception.getMessage().contains(ORG_ID));
        verify(outboundRequestHandlerService, never()).fetchUsingGetWithHeaders(anyString(), anyMap());
    }
}
