package org.sunbird.trending.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class TrendingServiceImplTest {

    @Mock private CbExtServerProperties serverProperties;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private ContentService contentService;

    private TrendingServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new TrendingServiceImpl();
        setField("serverProperties", serverProperties);
        setField("outboundRequestHandlerService", outboundRequestHandlerService);
        setField("redisCacheMgr", redisCacheMgr);
        setField("contentService", contentService);

        when(serverProperties.getRedisInsightIndex()).thenReturn(0);
        when(serverProperties.getSbApiKey()).thenReturn("apikey");
        when(serverProperties.getKmBaseHost()).thenReturn("http://km-host");
        when(serverProperties.getKmCompositeSearchPath()).thenReturn("/composite/search");
        when(serverProperties.getCbPlanEndDate()).thenReturn("31/12/2026");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = TrendingServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private Map<String, Object> buildRequestBody(Map<String, Object> filters, Integer limit) {
        Map<String, Object> requestBody = new HashMap<>();
        HashMap<String, Object> request = new HashMap<>();
        if (filters != null) {
            request.put(Constants.FILTERS, filters);
        }
        if (limit != null) {
            request.put(Constants.LIMIT, limit);
        }
        requestBody.put(Constants.REQUEST, request);
        return requestBody;
    }

    // ---------- trendingSearch ----------

    @Test
    void trendingSearch_emptyRequestBodyReturnsEmptyResponse() throws Exception {
        Map<String, Object> result = service.trendingSearch(new HashMap<>(), "token");

        assertNotNull(result);
        assertTrue(((Map<?, ?>) result.get(Constants.RESPONSE)).isEmpty());
    }

    @Test
    void trendingSearch_noTrendingIdsReturnsEmptyResponseMap() throws Exception {
        HashMap<String, Object> filter = new HashMap<>();
        filter.put(Constants.ORGANISATION, "org1");
        filter.put(Constants.CONTEXT_TYPE, new ArrayList<>(Arrays.asList("course")));
        filter.put(Constants.DESIGNATION, "Manager");

        when(redisCacheMgr.hget(anyString(), anyInt(), any())).thenReturn(new ArrayList<>());

        Map<String, Object> result = service.trendingSearch(buildRequestBody(filter, 5), "token");

        Map<?, ?> response = (Map<?, ?>) result.get(Constants.RESPONSE);
        assertNotNull(response);
    }

    @Test
    void trendingSearch_acbpContextTypeUsesManualCoursesRedisKey() throws Exception {
        HashMap<String, Object> filter = new HashMap<>();
        filter.put(Constants.ORGANISATION, "org1");
        filter.put(Constants.CONTEXT_TYPE, new ArrayList<>(Arrays.asList(Constants.ACBP_KEY)));
        filter.put(Constants.DESIGNATION, "Manager");

        when(redisCacheMgr.hget(anyString(), anyInt(), any())).thenReturn(Arrays.asList("id1,id2", "id3"));

        Map<String, Object> compositeSearchResponse = new HashMap<>();
        Map<String, Object> resultMap = new HashMap<>();
        List<Map<String, Object>> contentList = new ArrayList<>();
        Map<String, Object> content1 = new HashMap<>();
        content1.put(Constants.IDENTIFIER, "id1");
        contentList.add(content1);
        resultMap.put(Constants.CONTENT, contentList);
        compositeSearchResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(compositeSearchResponse);

        Map<String, Object> result = service.trendingSearch(buildRequestBody(filter, 5), "token");

        Map<?, ?> response = (Map<?, ?>) result.get(Constants.RESPONSE);
        assertNotNull(response);
        assertFalse(result.containsKey(Constants.CONTENT));
        assertFalse(result.containsKey(Constants.COUNT));
    }

    @Test
    void trendingSearch_nonAcbpContextTypeWithCompositeSearchResults() throws Exception {
        HashMap<String, Object> filter = new HashMap<>();
        filter.put(Constants.ORGANISATION, "org1");
        filter.put(Constants.CONTEXT_TYPE, new ArrayList<>(Arrays.asList("course")));

        when(redisCacheMgr.hget(anyString(), anyInt(), any())).thenReturn(Arrays.asList("id1,id2"));

        Map<String, Object> compositeSearchResponse = new HashMap<>();
        Map<String, Object> resultMap = new HashMap<>();
        List<Map<String, Object>> contentList = new ArrayList<>();
        Map<String, Object> content1 = new HashMap<>();
        content1.put(Constants.IDENTIFIER, "id1");
        Map<String, Object> content2 = new HashMap<>();
        content2.put(Constants.IDENTIFIER, "id2");
        contentList.add(content1);
        contentList.add(content2);
        // duplicate id - should be ignored by de-dup logic
        contentList.add(content1);
        resultMap.put(Constants.CONTENT, contentList);
        compositeSearchResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(compositeSearchResponse);

        Map<String, Object> result = service.trendingSearch(buildRequestBody(filter, 5), "token");

        Map<?, ?> response = (Map<?, ?>) result.get(Constants.RESPONSE);
        assertNotNull(response);
        assertTrue(response.containsKey("course"));
    }

    @Test
    void trendingSearch_compositeSearchReturnsNullHandledGracefully() throws Exception {
        HashMap<String, Object> filter = new HashMap<>();
        filter.put(Constants.ORGANISATION, "org1");
        filter.put(Constants.CONTEXT_TYPE, new ArrayList<>(Arrays.asList("course")));

        when(redisCacheMgr.hget(anyString(), anyInt(), any())).thenReturn(Arrays.asList("id1"));
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(null);

        Map<String, Object> result = service.trendingSearch(buildRequestBody(filter, 5), "token");

        Map<?, ?> response = (Map<?, ?>) result.get(Constants.RESPONSE);
        assertNotNull(response);
    }

    // ---------- fetchIds ----------

    @Test
    void fetchIds_blankStringReturnsEmptyList() {
        List<String> result = service.fetchIds("", 5, "type");
        assertTrue(result.isEmpty());
    }

    @Test
    void fetchIds_nullStringReturnsEmptyList() {
        List<String> result = service.fetchIds(null, 5, "type");
        assertTrue(result.isEmpty());
    }

    @Test
    void fetchIds_withinLimitReturnsAllIds() {
        List<String> result = service.fetchIds("id1,id2", 5, "type");
        assertEquals(2, result.size());
    }

    @Test
    void fetchIds_exceedsLimitTruncatesList() {
        List<String> result = service.fetchIds("id1,id2,id3", 2, "type");
        assertEquals(2, result.size());
        assertEquals("id1", result.get(0));
    }

    // ---------- compositeSearch ----------

    @Test
    void compositeSearch_delegatesToOutboundHandler() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESULT, new HashMap<>());
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(apiResponse);

        Map<String, Object> result = service.compositeSearch(Arrays.asList("id1"), "token");

        assertEquals(apiResponse, result);
    }

    // ---------- trendingContentSearch ----------

    @Test
    void trendingContentSearch_missingRequestReturnsBadRequest() throws Exception {
        SBApiResponse response = service.trendingContentSearch(new HashMap<>(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("Request is Missing", response.get(Constants.MESSAGE));
    }

    @Test
    void trendingContentSearch_missingFilterReturnsBadRequest() throws Exception {
        Map<String, Object> requestBody = new HashMap<>();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.LIMIT, 5);
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.trendingContentSearch(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Filter is Missing", response.get(Constants.MESSAGE));
    }

    @Test
    void trendingContentSearch_missingContextTypeReturnsBadRequest() throws Exception {
        Map<String, Object> requestBody = new HashMap<>();
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> filter = new HashMap<>();
        filter.put(Constants.ORGANISATION, "org1");
        request.put(Constants.FILTERS, filter);
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.trendingContentSearch(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("ContextType is Missing", response.get(Constants.MESSAGE));
    }

    @Test
    void trendingContentSearch_missingOrganisationReturnsBadRequest() throws Exception {
        Map<String, Object> requestBody = new HashMap<>();
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> filter = new HashMap<>();
        filter.put(Constants.CONTEXT_TYPE, Arrays.asList("course"));
        request.put(Constants.FILTERS, filter);
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.trendingContentSearch(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Organization is Missing", response.get(Constants.MESSAGE));
    }

    @Test
    void trendingContentSearch_missingLimitReturnsBadRequest() throws Exception {
        Map<String, Object> requestBody = new HashMap<>();
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> filter = new HashMap<>();
        filter.put(Constants.CONTEXT_TYPE, Arrays.asList("course"));
        filter.put(Constants.ORGANISATION, "org1");
        request.put(Constants.FILTERS, filter);
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.trendingContentSearch(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Limit value is Missing", response.get(Constants.MESSAGE));
    }

    @Test
    void trendingContentSearch_success() throws Exception {
        Map<String, Object> requestBody = new HashMap<>();
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> filter = new HashMap<>();
        filter.put(Constants.CONTEXT_TYPE, Arrays.asList("course"));
        filter.put(Constants.ORGANISATION, "org1");
        request.put(Constants.FILTERS, filter);
        request.put(Constants.LIMIT, 5);
        requestBody.put(Constants.REQUEST, request);

        when(serverProperties.getPayloadToRedisKeyMapping())
                .thenReturn("{\"course\":\"courseRedisKey\"}");
        when(redisCacheMgr.hget(anyString(), anyInt(), any())).thenReturn(Arrays.asList("id1,id2"));

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.IDENTIFIER, "id1");
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(contentResponse);

        SBApiResponse response = service.trendingContentSearch(requestBody, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> content = (List<?>) response.get(Constants.CONTENT);
        assertNotNull(content);
        assertFalse(content.isEmpty());
    }

    @Test
    void trendingContentSearch_emptyContentDataSkipsAggregation() throws Exception {
        Map<String, Object> requestBody = new HashMap<>();
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> filter = new HashMap<>();
        filter.put(Constants.CONTEXT_TYPE, Arrays.asList("course"));
        filter.put(Constants.ORGANISATION, "org1");
        request.put(Constants.FILTERS, filter);
        request.put(Constants.LIMIT, 5);
        requestBody.put(Constants.REQUEST, request);

        when(serverProperties.getPayloadToRedisKeyMapping())
                .thenReturn("{\"course\":\"courseRedisKey\"}");
        when(redisCacheMgr.hget(anyString(), anyInt(), any())).thenReturn(Arrays.asList(""));

        SBApiResponse response = service.trendingContentSearch(requestBody, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> content = (List<?>) response.get(Constants.CONTENT);
        assertTrue(content.isEmpty());
    }

    @Test
    void trendingContentSearch_exceptionReturnsInternalServerError() throws Exception {
        Map<String, Object> requestBody = new HashMap<>();
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> filter = new HashMap<>();
        filter.put(Constants.CONTEXT_TYPE, Arrays.asList("course"));
        filter.put(Constants.ORGANISATION, "org1");
        request.put(Constants.FILTERS, filter);
        request.put(Constants.LIMIT, 5);
        requestBody.put(Constants.REQUEST, request);

        when(serverProperties.getPayloadToRedisKeyMapping()).thenReturn("not-valid-json");

        SBApiResponse response = service.trendingContentSearch(requestBody, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }
}
