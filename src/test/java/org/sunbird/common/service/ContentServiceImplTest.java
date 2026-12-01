package org.sunbird.common.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sunbird.cache.DataCacheMgr;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ContentServiceImplTest {

    private ContentServiceImpl service;
    private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    private CbExtServerProperties serverConfig;
    private RedisCacheMgr redisCacheMgr;
    private DataCacheMgr dataCacheMgr;

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = ContentServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    @BeforeEach
    void setUp() throws Exception {
        service = new ContentServiceImpl();
        outboundRequestHandlerService = mock(OutboundRequestHandlerServiceImpl.class);
        serverConfig = new CbExtServerProperties();
        redisCacheMgr = mock(RedisCacheMgr.class);
        dataCacheMgr = new DataCacheMgr();

        serverConfig.setContentHost("http://content-host");
        serverConfig.setHierarchyEndPoint("/hierarchy");
        serverConfig.setUserCoursesList("/user/{userUUID}/courses");
        serverConfig.setCourseServiceHost("http://course-host");
        serverConfig.setParticipantsEndPoint("/participants");
        serverConfig.setSbApiKey("api-key");
        serverConfig.setAssessmentHost("http://assessment-host");
        serverConfig.setAssessmentHierarchyReadPath("/assess/do_123/hierarchy");
        serverConfig.setAssessmentQuestionListPath("/assess/questions/list");
        serverConfig.setContentSearchPrimaryCategoryFilter("Course");
        serverConfig.setKmBaseHost("http://km-host");
        serverConfig.setKmBaseContentSearch("/content/search");
        serverConfig.setContentReadEndPoint("/content/read");
        serverConfig.setContentReadEndPointFields("?fields=");
        serverConfig.setLimitForSearch("10");
        serverConfig.setDefaultContentProperties("name,status");
        serverConfig.setProgressUpdateEndPoint("/progress/update");

        setField(service, "outboundRequestHandlerService", outboundRequestHandlerService);
        setField(service, "serverConfig", serverConfig);
        setField(service, "mapper", new ObjectMapper());
        setField(service, "redisCacheMgr", redisCacheMgr);
        setField(service, "dataCacheMgr", dataCacheMgr);
        setField(service, "cbExtServerProperties", serverConfig);
    }

    private Map<String, Object> sunbirdApiRespMap(String responseCode) {
        Map<String, Object> map = new HashMap<>();
        map.put("responseCode", responseCode);
        return map;
    }

    private Map<String, Object> sunbirdApiRespWithBatch(String responseCode, int count, List<String> participants) {
        Map<String, Object> map = new HashMap<>();
        map.put("responseCode", responseCode);
        Map<String, Object> result = new HashMap<>();
        Map<String, Object> batch = new HashMap<>();
        batch.put("count", count);
        batch.put("participants", participants);
        result.put("batch", batch);
        map.put("result", result);
        return map;
    }

    // ---------- getHeirarchyResponse ----------

    @Test
    void getHeirarchyResponseReturnsResponseWhenOk() {
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(sunbirdApiRespMap("Ok"));
        assertEquals("Ok", service.getHeirarchyResponse("do_123").getResponseCode());
    }

    @Test
    void getHeirarchyResponseReturnsNullWhenFetchResultIsNull() {
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(null);
        assertNull(service.getHeirarchyResponse("do_123"));
    }

    @Test
    void getHeirarchyResponseReturnsNullWhenResponseCodeNotOk() {
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(sunbirdApiRespMap("CLIENT_ERROR"));
        assertNull(service.getHeirarchyResponse("do_123"));
    }

    // ---------- getUserCourseListResponse ----------

    @Test
    void getUserCourseListResponseReturnsResponseWhenOk() {
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(sunbirdApiRespMap("Ok"));
        assertEquals("Ok", service.getUserCourseListResponse("token", "user1", "org1").getResponseCode());
    }

    @Test
    void getUserCourseListResponseReturnsNullWhenNotOk() {
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(sunbirdApiRespMap("FAILED"));
        assertNull(service.getUserCourseListResponse("token", "user1", "org1"));
    }

    // ---------- getParticipantsList ----------

    @Test
    void getParticipantsListAggregatesParticipantsAcrossBatchesAndHandlesErrors() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(sunbirdApiRespWithBatch("Ok", 2, Arrays.asList("u1", "u2")))
                .thenReturn(sunbirdApiRespMap("FAILED"))
                .thenThrow(new RuntimeException("boom"));

        List<String> result = service.getParticipantsList("token", Arrays.asList("b1", "b2", "b3"));

        assertEquals(Arrays.asList("u1", "u2"), result);
    }

    // ---------- getParticipantsForBatch ----------

    @Test
    void getParticipantsForBatchReturnsParticipantsWhenOk() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(sunbirdApiRespWithBatch("Ok", 1, Collections.singletonList("u1")));
        assertEquals(Collections.singletonList("u1"), service.getParticipantsForBatch("token", "b1"));
    }

    @Test
    void getParticipantsForBatchReturnsEmptyWhenNotOk() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(sunbirdApiRespMap("FAILED"));
        assertTrue(service.getParticipantsForBatch("token", "b1").isEmpty());
    }

    @Test
    void getParticipantsForBatchReturnsEmptyOnException() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("boom"));
        assertTrue(service.getParticipantsForBatch("token", "b1").isEmpty());
    }

    // ---------- getAssessmentHierachyResponse ----------

    @Test
    void getAssessmentHierachyResponseReturnsResponseWhenOk() {
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(sunbirdApiRespMap("Ok"));
        assertEquals("Ok", service.getAssessmentHierachyResponse("assess1").getResponseCode());
    }

    @Test
    void getAssessmentHierachyResponseReturnsNullWhenNotOk() {
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(sunbirdApiRespMap("FAILED"));
        assertNull(service.getAssessmentHierachyResponse("assess1"));
    }

    // ---------- getQuestionListDetails ----------

    @Test
    void getQuestionListDetailsReturnsResponseWhenOk() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(sunbirdApiRespMap("Ok"));
        assertEquals("Ok", service.getQuestionListDetails(Arrays.asList("q1")).getResponseCode());
    }

    @Test
    void getQuestionListDetailsReturnsNullWhenNotOk() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(sunbirdApiRespMap("FAILED"));
        assertNull(service.getQuestionListDetails(Arrays.asList("q1")));
    }

    // ---------- searchLiveContent ----------

    @Test
    void searchLiveContentThreeArgReturnsResponseWhenOk() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(apiResponse);
        Map<String, Object> result = service.searchLiveContent("org1", "do_rc_123", "channel1");
        assertEquals("OK", result.get(Constants.RESPONSE_CODE));
    }

    @Test
    void searchLiveContentThreeArgReturnsNullWhenNotOk() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(null);
        assertNull(service.searchLiveContent("", "do_123", ""));
    }

    @Test
    void searchLiveContentOneArgDelegates() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(apiResponse);
        assertEquals("OK", service.searchLiveContent("do_123").get(Constants.RESPONSE_CODE));
    }

    @Test
    void searchLiveContentTwoArgDelegates() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(apiResponse);
        assertEquals("OK", service.searchLiveContent("org1", "do_123").get(Constants.RESPONSE_CODE));
    }

    // ---------- getHierarchyResponseMap ----------

    @Test
    void getHierarchyResponseMapReturnsResponseWhenPresent() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(apiResponse);
        assertEquals(apiResponse, service.getHierarchyResponseMap("do_123"));
    }

    @Test
    void getHierarchyResponseMapReturnsEmptyMapWhenResponseEmpty() {
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(null);
        assertTrue(service.getHierarchyResponseMap("do_123").isEmpty());
    }

    // ---------- getParentIdentifier / getContentType ----------

    @Test
    void getParentIdentifierReturnsParentWhenPresent() {
        Map<String, Object> contentMap = new HashMap<>();
        contentMap.put(Constants.PARENT, "parent_do_1");
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.CONTENT, contentMap);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        apiResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(apiResponse);
        assertEquals("parent_do_1", service.getParentIdentifier("do_123"));
    }

    @Test
    void getParentIdentifierReturnsEmptyWhenHierarchyMissing() {
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(null);
        assertEquals("", service.getParentIdentifier("do_123"));
    }

    @Test
    void getContentTypeReturnsTypeWhenPresent() {
        Map<String, Object> contentMap = new HashMap<>();
        contentMap.put(Constants.CONTENT_TYPE_KEY, "Course");
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.CONTENT, contentMap);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        apiResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(apiResponse);
        assertEquals("Course", service.getContentType("do_123"));
    }

    // ---------- searchLiveContentByContentIds ----------

    @Test
    void searchLiveContentByContentIdsReturnsResponseWhenOk() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(apiResponse);
        assertEquals("OK", service.searchLiveContentByContentIds(Arrays.asList("do_1", "do_2"))
                .get(Constants.RESPONSE_CODE));
    }

    @Test
    void searchLiveContentByContentIdsReturnsNullWhenNotOk() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(null);
        assertNull(service.searchLiveContentByContentIds(Arrays.asList("do_1")));
    }

    // ---------- getLiveContentDetails ----------

    @Test
    void getLiveContentDetailsPopulatesContentInfoMapWithVariousFieldTypes() {
        Map<String, Object> content1 = new HashMap<>();
        content1.put(Constants.IDENTIFIER, "do_1");
        content1.put("leafNodesCount", 5);
        content1.put(Constants.CREATED_FOR, Collections.singletonList("org_1"));
        content1.put("name", "Course One");

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.COUNT, 1);
        result.put(Constants.CONTENT, Collections.singletonList(content1));

        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        apiResponse.put(Constants.RESULT, result);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(apiResponse);

        Map<String, Map<String, String>> contentInfoMap = new HashMap<>();
        service.getLiveContentDetails(Arrays.asList("do_1"),
                Arrays.asList("leafNodesCount", Constants.CREATED_FOR, "name"), contentInfoMap);

        assertTrue(contentInfoMap.containsKey("do_1"));
        Map<String, String> info = contentInfoMap.get("do_1");
        assertEquals("5", info.get("leafNodesCount"));
        assertEquals("org_1", info.get(Constants.COURSE_ORG_ID));
        assertEquals("Course One", info.get("name"));
    }

    @Test
    void getLiveContentDetailsSkipsAlreadyPresentIds() {
        Map<String, Object> content1 = new HashMap<>();
        content1.put(Constants.IDENTIFIER, "do_1");
        content1.put("name", "Course One");

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.COUNT, 1);
        result.put(Constants.CONTENT, Collections.singletonList(content1));

        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        apiResponse.put(Constants.RESULT, result);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(apiResponse);

        Map<String, Map<String, String>> contentInfoMap = new HashMap<>();
        contentInfoMap.put("do_1", new HashMap<>());

        service.getLiveContentDetails(Arrays.asList("do_1"), Arrays.asList("name"), contentInfoMap);

        assertTrue(contentInfoMap.get("do_1").isEmpty());
    }

    @Test
    void getLiveContentDetailsHandlesExceptionGracefully() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("boom"));
        Map<String, Map<String, String>> contentInfoMap = new HashMap<>();
        service.getLiveContentDetails(Arrays.asList("do_1"), Arrays.asList("name"), contentInfoMap);
        assertTrue(contentInfoMap.isEmpty());
    }

    // ---------- readContent ----------

    @Test
    void readContentOneArgDelegatesToTwoArgWithEmptyFields() {
        Map<String, Object> contentMap = new HashMap<>();
        contentMap.put("name", "Course One");
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.CONTENT, contentMap);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        apiResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(apiResponse);
        assertEquals(contentMap, service.readContent("do_123"));
    }

    @Test
    void readContentTwoArgWithFieldsAppendsFieldsToUrlAndReturnsContent() {
        Map<String, Object> contentMap = new HashMap<>();
        contentMap.put("name", "Course One");
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.CONTENT, contentMap);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        apiResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(apiResponse);
        assertEquals(contentMap, service.readContent("do_123", Arrays.asList("name", "status")));
    }

    @Test
    void readContentReturnsNullWhenNotOk() {
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(null);
        assertNull(service.readContent("do_123"));
    }

    // ---------- searchContent ----------

    @Test
    void searchContentAccumulatesResultsFromSinglePage() {
        Map<String, Object> content1 = new HashMap<>();
        content1.put(Constants.IDENTIFIER, "do_1");

        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.COUNT, 1);
        resultMap.put(Constants.CONTENT, Collections.singletonList(content1));

        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        apiResponse.put(Constants.RESULT, resultMap);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(apiResponse);

        List<Map<String, Object>> result = service.searchContent("tag1");
        assertEquals(1, result.size());
        assertEquals("do_1", result.get(0).get(Constants.IDENTIFIER));
    }

    // ---------- readContentFromCache ----------

    @Test
    void readContentFromCacheReturnsFromDataCacheWhenPresentAndSufficient() {
        Map<String, Object> cached = new HashMap<>();
        cached.put("name", "cached-name");
        cached.put("status", "Live");
        dataCacheMgr.putContentInCache("do_1", cached);

        Map<String, Object> result = service.readContentFromCache("do_1", Arrays.asList("name", "status"));
        assertEquals(cached, result);
    }

    @Test
    void readContentFromCacheFallsBackToContentReadWhenRedisBlank() {
        when(redisCacheMgr.getContentFromCache(anyString())).thenReturn("");
        Map<String, Object> contentMap = new HashMap<>();
        contentMap.put("name", "from-content-api");
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.CONTENT, contentMap);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        apiResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(apiResponse);

        Map<String, Object> result = service.readContentFromCache("do_2", Arrays.asList("name", "status"));
        assertEquals(contentMap, result);
    }

    @Test
    void readContentFromCacheParsesRedisJsonAndCachesIt() throws Exception {
        when(redisCacheMgr.getContentFromCache(anyString()))
                .thenReturn("{\"name\":\"redis-name\",\"status\":\"Live\",\"extra\":\"ignored-by-filter\"}");

        Map<String, Object> result = service.readContentFromCache("do_3", Arrays.asList("name", "status"));
        assertEquals("redis-name", result.get("name"));
        assertEquals("Live", result.get("status"));
        assertTrue(!result.containsKey("extra"));
    }

    @Test
    void readContentFromCacheUsesDefaultFieldsWhenNoneProvided() {
        when(redisCacheMgr.getContentFromCache(anyString())).thenReturn("");
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(null);
        Map<String, Object> result = service.readContentFromCache("do_4", Collections.emptyList());
        assertNull(result);
    }

    @Test
    void readContentFromCacheFallsBackOnMalformedRedisJson() {
        when(redisCacheMgr.getContentFromCache(anyString())).thenReturn("not-json");
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(null);
        assertNull(service.readContentFromCache("do_5", Arrays.asList("name")));
    }

    // ---------- readContentFromRedisCache ----------

    @Test
    void readContentFromRedisCacheParsesValidJson() {
        when(redisCacheMgr.getContentFromCache(anyString()))
                .thenReturn("{\"name\":\"redis-name\"}");
        Map<String, Object> result = service.readContentFromRedisCache("do_6", Arrays.asList("name"));
        assertEquals("redis-name", result.get("name"));
    }

    @Test
    void readContentFromRedisCacheFallsBackWhenBlank() {
        when(redisCacheMgr.getContentFromCache(anyString())).thenReturn(null);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(null);
        assertNull(service.readContentFromRedisCache("do_7", Arrays.asList("name")));
    }

    @Test
    void readContentFromRedisCacheFallsBackOnMalformedJson() {
        when(redisCacheMgr.getContentFromCache(anyString())).thenReturn("not-json");
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(null);
        assertNull(service.readContentFromRedisCache("do_8", Collections.emptyList()));
    }

    // ---------- updateContentProgress ----------

    private Map<String, Object> progressReqBody() {
        Map<String, Object> reqBody = new HashMap<>();
        reqBody.put(Constants.IDENTIFIER, "do_123");
        reqBody.put(Constants.COURSE_ID, "course_1");
        reqBody.put(Constants.BATCH_ID, "batch_1");
        return reqBody;
    }

    @Test
    void updateContentProgressReturnsSuccessWhenApiOk() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put("responseCode", "OK");
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), anyMap(), anyMap()))
                .thenReturn(apiResponse);

        SBApiResponse outgoing = new SBApiResponse();
        String result = service.updateContentProgress("token", progressReqBody(), "user1", outgoing);
        assertEquals(Constants.SUCCESS, result);
    }

    @Test
    void updateContentProgressSetsErrorDetailsWhenApiNotOk() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put("responseCode", "FAILED");
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), anyMap(), anyMap()))
                .thenReturn(apiResponse);

        SBApiResponse outgoing = new SBApiResponse();
        String result = service.updateContentProgress("token", progressReqBody(), "user1", outgoing);
        assertEquals("", result);
        assertEquals(Constants.FAILED, outgoing.getParams().getStatus());
    }

    @Test
    void updateContentProgressHandlesExceptionGracefully() {
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), anyMap(), anyMap()))
                .thenReturn(null);

        SBApiResponse outgoing = new SBApiResponse();
        String result = service.updateContentProgress("token", progressReqBody(), "user1", outgoing);
        assertEquals("", result);
        assertEquals(Constants.FAILED, outgoing.getParams().getStatus());
    }

    // ---------- readChildCoursesFromCache ----------

    @Test
    void readChildCoursesFromCacheDelegatesToRedisCacheMgr() {
        Set<String> expected = Collections.singleton("child_1");
        when(redisCacheMgr.getSetFromCacheAsCommaSeparated(anyString())).thenReturn(expected);
        assertEquals(expected, service.readChildCoursesFromCache("parent_1"));
    }
}
