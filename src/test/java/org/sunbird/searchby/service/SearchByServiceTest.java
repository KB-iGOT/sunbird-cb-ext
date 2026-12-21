package org.sunbird.searchby.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.model.FracApiResponse;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.searchby.model.CompetencyInfo;
import org.sunbird.searchby.model.ProviderInfo;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class SearchByServiceTest {

    @Mock private CbExtServerProperties cbExtServerProperties;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private AccessTokenValidator accessTokenValidator;

    private SearchByService service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new SearchByService(cbExtServerProperties, redisCacheMgr, new ObjectMapper(),
                outboundRequestHandlerService, accessTokenValidator);

        when(cbExtServerProperties.getSbApiKey()).thenReturn("sbApiKey");
        when(cbExtServerProperties.getKmBaseHost()).thenReturn("http://km");
        when(cbExtServerProperties.getKmCompositeSearchPath()).thenReturn("/search");
        when(cbExtServerProperties.getFracHost()).thenReturn("http://frac");
        when(cbExtServerProperties.getFracSearchPath()).thenReturn("/fracsearch");
        when(cbExtServerProperties.getSbUrl()).thenReturn("http://sb");
        when(cbExtServerProperties.getSbOrgSearchPath()).thenReturn("/orgsearch");
        when(cbExtServerProperties.getOrgSearchListBatchSize()).thenReturn(50);
        when(cbExtServerProperties.getCompetencyV6SearchPrimaryCategoryFilter()).thenReturn(Arrays.asList("Course"));
        when(cbExtServerProperties.getMasterPositionListFileName()).thenReturn("positionMasterList.json");
        when(cbExtServerProperties.getRedisInsightIndex()).thenReturn(0);
        when(cbExtServerProperties.getCompetencySelectedVersion()).thenReturn("v1");
        Map<String, String> facetsMap = new HashMap<>();
        facetsMap.put("v1", "competencyArea,competencyType");
        when(cbExtServerProperties.getCompetencySelectedVersionFacetsMap()).thenReturn(facetsMap);
        when(cbExtServerProperties.getSbSearchServiceHost()).thenReturn("http://sbsearch");
        when(cbExtServerProperties.getSbCompositeV4Search()).thenReturn("/v4search");
        when(cbExtServerProperties.getFrameworkReadEndpoint()).thenReturn("/fwread/");
        when(cbExtServerProperties.getKcmFrameworkName()).thenReturn("kcmFramework");
    }

    // ---------------- getCompetencyDetails ----------------

    @Test
    void getCompetencyDetails_cachedValuesReturned() throws Exception {
        when(redisCacheMgr.getCache(Constants.COMPETENCY_CACHE_NAME))
                .thenReturn("{\"comm\":{\"name\":\"comm\",\"status\":\"Verified\"}}");

        Collection<CompetencyInfo> result = service.getCompetencyDetails("token");

        assertEquals(1, result.size());
    }

    @Test
    void getCompetencyDetails_notCached_updatesSuccessfully() throws Exception {
        when(redisCacheMgr.getCache(Constants.COMPETENCY_CACHE_NAME)).thenReturn(null);

        Map<String, Object> compositeSearchRes = compositeSearchResponseWithCompetencyFacets();
        Map<String, Object> fracSearchRes = fracSearchResponseForCompetency();

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes)
                .thenReturn(fracSearchRes);

        Collection<CompetencyInfo> result = service.getCompetencyDetails("token");

        assertEquals(1, result.size());
        CompetencyInfo info = result.iterator().next();
        assertEquals("communication", info.getCompetencyArea());
        assertEquals("behavioural", info.getCompetencyType());
    }

    @Test
    void getCompetencyDetails_facetsEmpty_throwsException() {
        when(redisCacheMgr.getCache(Constants.COMPETENCY_CACHE_NAME)).thenReturn(null);
        Map<String, Object> compositeSearchRes = new HashMap<>();
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FACETS, new ArrayList<>());
        compositeSearchRes.put(Constants.RESULT, result);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes);

        Exception ex = assertThrows(Exception.class, () -> service.getCompetencyDetails("token"));
        assertTrue(ex.getMessage().contains("Failed to get facets"));
    }

    @Test
    void getCompetencyDetails_fracResponseEmpty_throwsException() {
        when(redisCacheMgr.getCache(Constants.COMPETENCY_CACHE_NAME)).thenReturn(null);
        Map<String, Object> compositeSearchRes = compositeSearchResponseWithCompetencyFacets();
        Map<String, Object> fracSearchRes = new HashMap<>();
        fracSearchRes.put(Constants.RESPONSE_DATA, new ArrayList<>());

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes)
                .thenReturn(fracSearchRes);

        Exception ex = assertThrows(Exception.class, () -> service.getCompetencyDetails("token"));
        assertTrue(ex.getMessage().contains("Failed to get competency info"));
    }

    private Map<String, Object> compositeSearchResponseWithCompetencyFacets() {
        Map<String, Object> facetValue = new HashMap<>();
        facetValue.put(Constants.NAME, "communication");
        facetValue.put(Constants.COUNT, 5);

        Map<String, Object> facet = new HashMap<>();
        facet.put(Constants.NAME, Constants.COMPETENCY_FACET_NAME);
        facet.put(Constants.VALUES, Collections.singletonList(facetValue));

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FACETS, Collections.singletonList(facet));

        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, result);
        return compositeSearchRes;
    }

    private Map<String, Object> fracSearchResponseForCompetency() {
        Map<String, String> additionalProps = new HashMap<>();
        additionalProps.put(Constants.COMPETENCY_AREA, "communication");
        additionalProps.put(Constants.COMPETENCY_TYPE, "behavioural");

        Map<String, Object> respObj = new HashMap<>();
        respObj.put(Constants.NAME, "communication");
        respObj.put(Constants.ADDITIONAL_PROPERTIES, additionalProps);
        respObj.put(Constants.DESCRIPTION, "desc");
        respObj.put(Constants.ID, "id1");
        respObj.put(Constants.SOURCE, "src");
        respObj.put(Constants.STATUS, "Verified");

        Map<String, Object> fracSearchRes = new HashMap<>();
        fracSearchRes.put(Constants.RESPONSE_DATA, Collections.singletonList(respObj));
        return fracSearchRes;
    }

    // ---------------- getProviderDetails ----------------

    @Test
    void getProviderDetails_cachedValuesReturned() throws Exception {
        when(redisCacheMgr.getCache(Constants.PROVIDER_CACHE_NAME))
                .thenReturn("{\"org1\":{\"name\":\"org1\"}}");

        Collection<ProviderInfo> result = service.getProviderDetails("token");

        assertEquals(1, result.size());
    }

    @Test
    void getProviderDetails_notCached_updatesSuccessfullyWithPagination() throws Exception {
        when(redisCacheMgr.getCache(Constants.PROVIDER_CACHE_NAME)).thenReturn(null);
        when(cbExtServerProperties.getOrgSearchListBatchSize()).thenReturn(1);

        Map<String, Object> compositeSearchRes = compositeSearchResponseWithTwoProviderFacets();
        Map<String, Object> orgSearchResBatch1 = orgSearchResponse("org1");
        Map<String, Object> orgSearchResBatch2 = orgSearchResponse("org2");

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes)
                .thenReturn(orgSearchResBatch1)
                .thenReturn(orgSearchResBatch2);

        Collection<ProviderInfo> result = service.getProviderDetails("token");

        assertEquals(2, result.size());
    }

    @Test
    void getProviderDetails_facetsEmpty_throwsException() {
        when(redisCacheMgr.getCache(Constants.PROVIDER_CACHE_NAME)).thenReturn(null);
        Map<String, Object> compositeSearchRes = new HashMap<>();
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FACETS, new ArrayList<>());
        compositeSearchRes.put(Constants.RESULT, result);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes);

        Exception ex = assertThrows(Exception.class, () -> service.getProviderDetails("token"));
        assertTrue(ex.getMessage().contains("Failed to get facets"));
    }

    @Test
    void getProviderDetails_orgResponseEmpty_throwsException() {
        when(redisCacheMgr.getCache(Constants.PROVIDER_CACHE_NAME)).thenReturn(null);
        Map<String, Object> compositeSearchRes = compositeSearchResponseWithTwoProviderFacets();
        Map<String, Object> emptyOrgSearchRes = orgSearchResponseEmptyContent();

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes)
                .thenReturn(emptyOrgSearchRes);

        assertThrows(Exception.class, () -> service.getProviderDetails("token"));
    }

    private Map<String, Object> compositeSearchResponseWithTwoProviderFacets() {
        Map<String, Object> facetValue1 = new HashMap<>();
        facetValue1.put(Constants.NAME, "org1");
        facetValue1.put(Constants.COUNT, 3);
        Map<String, Object> facetValue2 = new HashMap<>();
        facetValue2.put(Constants.NAME, "org2");
        facetValue2.put(Constants.COUNT, 7);

        Map<String, Object> facet = new HashMap<>();
        facet.put(Constants.NAME, Constants.SOURCE);
        facet.put(Constants.VALUES, Arrays.asList(facetValue1, facetValue2));

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FACETS, Collections.singletonList(facet));

        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, result);
        return compositeSearchRes;
    }

    private Map<String, Object> orgSearchResponse(String channelName) {
        Map<String, Object> respObj = new HashMap<>();
        respObj.put(Constants.CHANNEL, channelName);
        respObj.put(Constants.DESCRIPTION, "desc-" + channelName);
        respObj.put(Constants.IMG_URL_KEY, "http://logo/" + channelName);
        respObj.put(Constants.ID, "id-" + channelName);

        Map<String, Object> response = new HashMap<>();
        response.put(Constants.CONTENT, Collections.singletonList(respObj));

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, response);

        Map<String, Object> orgSearchRes = new HashMap<>();
        orgSearchRes.put(Constants.RESULT, result);
        return orgSearchRes;
    }

    private Map<String, Object> orgSearchResponseEmptyContent() {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.CONTENT, new ArrayList<>());

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, response);

        Map<String, Object> orgSearchRes = new HashMap<>();
        orgSearchRes.put(Constants.RESULT, result);
        return orgSearchRes;
    }

    // ---------------- listPositions ----------------

    @Test
    void listPositions_cachedValuesReturned() {
        Map<String, Object> cachedMap = new HashMap<>();
        cachedMap.put(Constants.POSITIONS_CACHE_NAME, Collections.singletonList(
                new HashMap<String, Object>() {{
                    put("id", "p1");
                    put("name", "Position One");
                    put("description", "desc");
                }}));
        when(redisCacheMgr.getCache(Constants.POSITIONS_CACHE_NAME))
                .thenReturn("{\"positions\":[{\"id\":\"p1\",\"name\":\"Position One\",\"description\":\"desc\"}]}");

        FracApiResponse response = service.listPositions("token");

        assertEquals(HttpStatus.OK.value(), response.getStatusInfo().getStatusCode());
        assertNotNull(response.getResponseData());
    }

    @Test
    void listPositions_notCached_updatesSuccessfullyFromRealResource() {
        when(redisCacheMgr.getCache(Constants.POSITIONS_CACHE_NAME)).thenReturn(null);
        Map<String, Object> respObj = new HashMap<>();
        respObj.put(Constants.ID, "pid-extra");
        respObj.put(Constants.NAME, "ZZZ_TEST_POSITION_NOT_IN_FILE");
        respObj.put(Constants.DESCRIPTION, "extra position");
        Map<String, Object> fracSearchRes = new HashMap<>();
        fracSearchRes.put(Constants.RESPONSE_DATA, Collections.singletonList(respObj));
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(fracSearchRes);

        FracApiResponse response = service.listPositions("token");

        assertEquals(HttpStatus.OK.value(), response.getStatusInfo().getStatusCode());
        assertNotNull(response.getResponseData());
        assertFalse(response.getResponseData().isEmpty());
    }

    @Test
    void listPositions_innerException_missingResourceSetsInternalServerError() {
        when(redisCacheMgr.getCache(Constants.POSITIONS_CACHE_NAME)).thenReturn(null);
        when(cbExtServerProperties.getMasterPositionListFileName()).thenReturn("no-such-file-xyz.json");

        FracApiResponse response = service.listPositions("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR.value(), response.getStatusInfo().getStatusCode());
        assertNotNull(response.getStatusInfo().getErrorMessage());
    }

    @Test
    void listPositions_outerException_malformedCacheSetsInternalServerError() {
        when(redisCacheMgr.getCache(Constants.POSITIONS_CACHE_NAME)).thenReturn("not-valid-json{{{");

        FracApiResponse response = service.listPositions("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR.value(), response.getStatusInfo().getStatusCode());
    }

    // ---------------- listCompetenciesByOrg ----------------

    @Test
    void listCompetenciesByOrg_blankUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.listCompetenciesByOrg("org1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void listCompetenciesByOrg_emptyCourseIdList_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(redisCacheMgr.hget(anyString(), any(Integer.class), anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.listCompetenciesByOrg("org1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void listCompetenciesByOrg_competencyMapEmpty_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(redisCacheMgr.hget(anyString(), any(Integer.class), anyString()))
                .thenReturn(Collections.singletonList("course1,course2"));
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.listCompetenciesByOrg("org1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("Competency map is empty", response.getParams().getErrmsg());
    }

    @Test
    void listCompetenciesByOrg_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(redisCacheMgr.hget(anyString(), any(Integer.class), anyString()))
                .thenReturn(Collections.singletonList("course1,course2"));

        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.CONTENT, Collections.singletonList(new HashMap<>()));
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(compositeSearchRes);

        SBApiResponse response = service.listCompetenciesByOrg("org1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult());
    }

    @Test
    void listCompetenciesByOrg_largeIdentifierList_usesChunkedSearch() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 25; i++) {
            if (i > 0) sb.append(",");
            sb.append("course").append(i);
        }
        when(redisCacheMgr.hget(anyString(), any(Integer.class), anyString()))
                .thenReturn(Collections.singletonList(sb.toString()));

        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.CONTENT, Collections.singletonList(new HashMap<>()));
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(compositeSearchRes);

        SBApiResponse response = service.listCompetenciesByOrg("org1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void listCompetenciesByOrg_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString()))
                .thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.listCompetenciesByOrg("org1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------------- getCompetencyDetailsV2 ----------------

    @Test
    void getCompetencyDetailsV2_success() {
        Map<String, Object> compositeSearchRes = v2CompositeSearchResponse();
        Map<String, Object> frameworkRes = v2FrameworkResponse();

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(compositeSearchRes);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(frameworkRes);

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> content = (List<?>) response.getResult().get(Constants.CONTENT);
        assertNotNull(content);
        assertEquals(1, content.size());
    }

    @Test
    void getCompetencyDetailsV2_compositeSearchResultMissing_returnsInternalServerError() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void getCompetencyDetailsV2_frameworkResultMissing_returnsInternalServerError() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(v2CompositeSearchResponse());
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(new HashMap<>());

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void getCompetencyDetailsV2_emptyFacetsOrCategories_returnsInternalServerError() {
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FACETS, new ArrayList<>());
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, result);

        Map<String, Object> frameworkMap = new HashMap<>();
        frameworkMap.put(Constants.CATEGORIES, new ArrayList<>());
        Map<String, Object> fwResult = new HashMap<>();
        fwResult.put(Constants.FRAMEWORK, frameworkMap);
        Map<String, Object> frameworkRes = new HashMap<>();
        frameworkRes.put(Constants.RESULT, fwResult);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(compositeSearchRes);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(frameworkRes);

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    private Map<String, Object> v2CompositeSearchResponse() {
        Map<String, Object> areaFacetValue = new HashMap<>();
        areaFacetValue.put(Constants.NAME, "AreaOne");
        areaFacetValue.put(Constants.COUNT, 5);
        Map<String, Object> areaFacet = new HashMap<>();
        areaFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_AREA_NAME);
        areaFacet.put(Constants.VALUES, Collections.singletonList(areaFacetValue));

        Map<String, Object> themeFacetValue = new HashMap<>();
        themeFacetValue.put(Constants.NAME, "ThemeOne");
        themeFacetValue.put(Constants.COUNT, 3);
        Map<String, Object> themeFacet = new HashMap<>();
        themeFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_THEME_NAME);
        themeFacet.put(Constants.VALUES, Collections.singletonList(themeFacetValue));

        Map<String, Object> subThemeFacetValue = new HashMap<>();
        subThemeFacetValue.put(Constants.NAME, "SubThemeOne");
        subThemeFacetValue.put(Constants.COUNT, 1);
        Map<String, Object> subThemeFacet = new HashMap<>();
        subThemeFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_SUB_THEME_NAME);
        subThemeFacet.put(Constants.VALUES, Collections.singletonList(subThemeFacetValue));

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FACETS, Arrays.asList(areaFacet, themeFacet, subThemeFacet));

        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, result);
        return compositeSearchRes;
    }

    @Test
    void getCompetencyDetailsV2_findFacetByNameLoopsAndMisses_coversBothBranches() {
        // Theme facet has two values: the first does not match the theme term name,
        // forcing the inner for-each loop in findFacetByName to continue (iterate again)
        // before it finds "themeone" as the second value.
        Map<String, Object> areaFacetValue = new HashMap<>();
        areaFacetValue.put(Constants.NAME, "AreaOne");
        areaFacetValue.put(Constants.COUNT, 5);
        Map<String, Object> areaFacet = new HashMap<>();
        areaFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_AREA_NAME);
        areaFacet.put(Constants.VALUES, Collections.singletonList(areaFacetValue));

        Map<String, Object> themeFacetValueMismatch = new HashMap<>();
        themeFacetValueMismatch.put(Constants.NAME, "Unrelated");
        themeFacetValueMismatch.put(Constants.COUNT, 1);
        Map<String, Object> themeFacetValueMatch = new HashMap<>();
        themeFacetValueMatch.put(Constants.NAME, "ThemeOne");
        themeFacetValueMatch.put(Constants.COUNT, 3);
        Map<String, Object> themeFacet = new HashMap<>();
        themeFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_THEME_NAME);
        themeFacet.put(Constants.VALUES, Arrays.asList(themeFacetValueMismatch, themeFacetValueMatch));

        // Sub-theme facet deliberately has no matching value for "SubThemeOne", so
        // findFacetByName falls through its outer loop and returns null.
        Map<String, Object> subThemeFacetValueMismatch = new HashMap<>();
        subThemeFacetValueMismatch.put(Constants.NAME, "Mismatch");
        subThemeFacetValueMismatch.put(Constants.COUNT, 1);
        Map<String, Object> subThemeFacet = new HashMap<>();
        subThemeFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_SUB_THEME_NAME);
        subThemeFacet.put(Constants.VALUES, Collections.singletonList(subThemeFacetValueMismatch));

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FACETS, Arrays.asList(areaFacet, themeFacet, subThemeFacet));
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, result);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(compositeSearchRes);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(v2FrameworkResponse());

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> content = (List<?>) response.getResult().get(Constants.CONTENT);
        assertNotNull(content);
        assertEquals(1, content.size());
    }

    private Map<String, Object> v2FrameworkResponse() {
        Map<String, String> addlProps = new HashMap<>();
        addlProps.put(Constants.DISPLAY_NAME, "Display Name");

        Map<String, Object> subThemeAssoc = new HashMap<>();
        subThemeAssoc.put(Constants.NAME, "SubThemeOne");

        Map<String, Object> themeAssoc = new HashMap<>();
        themeAssoc.put(Constants.NAME, "ThemeOne");

        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "AreaOne");
        areaTerm.put(Constants.REFID, "ref-area");
        areaTerm.put(Constants.IDENTIFIER, "id-area");
        areaTerm.put(Constants.DESCRIPTION, "area desc");
        areaTerm.put(Constants.ADDITIONAL_PROPERTIES, addlProps);
        areaTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(themeAssoc));

        Map<String, Object> themeTerm = new HashMap<>();
        themeTerm.put(Constants.NAME, "ThemeOne");
        themeTerm.put(Constants.REFID, "ref-theme");
        themeTerm.put(Constants.IDENTIFIER, "id-theme");
        themeTerm.put(Constants.DESCRIPTION, "theme desc");
        themeTerm.put(Constants.ADDITIONAL_PROPERTIES, addlProps);
        themeTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(subThemeAssoc));

        Map<String, Object> subThemeTerm = new HashMap<>();
        subThemeTerm.put(Constants.NAME, "SubThemeOne");
        subThemeTerm.put(Constants.REFID, "ref-subtheme");
        subThemeTerm.put(Constants.IDENTIFIER, "id-subtheme");
        subThemeTerm.put(Constants.DESCRIPTION, "subtheme desc");
        subThemeTerm.put(Constants.ADDITIONAL_PROPERTIES, addlProps);

        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put(Constants.NAME, Constants.COMPETENCYAREA);
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));

        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put(Constants.NAME, Constants.THEME);
        themeCategory.put(Constants.TERMS, Collections.singletonList(themeTerm));

        Map<String, Object> subThemeCategory = new HashMap<>();
        subThemeCategory.put(Constants.NAME, Constants.SUB_THEME);
        subThemeCategory.put(Constants.TERMS, Collections.singletonList(subThemeTerm));

        Map<String, Object> frameworkMap = new HashMap<>();
        frameworkMap.put(Constants.CATEGORIES, Arrays.asList(areaCategory, themeCategory, subThemeCategory));

        Map<String, Object> fwResult = new HashMap<>();
        fwResult.put(Constants.FRAMEWORK, frameworkMap);

        Map<String, Object> frameworkRes = new HashMap<>();
        frameworkRes.put(Constants.RESULT, fwResult);
        return frameworkRes;
    }

    // ---------------- additional branch-coverage tests ----------------

    @Test
    void listPositions_firstClauseFalse_secondClauseTrue_refreshesCache() {
        // Cached JSON parses into a non-empty map (ObjectUtils.isEmpty(positionMap) == false)
        // but it does NOT contain the POSITIONS_CACHE_NAME key, so
        // CollectionUtils.isEmpty(positionMap.get(POSITIONS_CACHE_NAME)) == true,
        // covering the remaining combination of the OR condition.
        when(redisCacheMgr.getCache(Constants.POSITIONS_CACHE_NAME))
                .thenReturn("{\"someOtherKey\":[]}");

        Map<String, Object> respObj = new HashMap<>();
        respObj.put(Constants.ID, "pid-extra2");
        respObj.put(Constants.NAME, "ZZZ_TEST_POSITION_REFRESH");
        respObj.put(Constants.DESCRIPTION, "extra position refresh");
        Map<String, Object> fracSearchRes = new HashMap<>();
        fracSearchRes.put(Constants.RESPONSE_DATA, Collections.singletonList(respObj));
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(fracSearchRes);

        FracApiResponse response = service.listPositions("token");

        assertEquals(HttpStatus.OK.value(), response.getStatusInfo().getStatusCode());
        assertNotNull(response.getResponseData());
        assertFalse(response.getResponseData().isEmpty());
    }

    @Test
    void getCompetencyDetails_unmatchedFacetNameAndEmptyValues_resultsEmpty() throws Exception {
        when(redisCacheMgr.getCache(Constants.COMPETENCY_CACHE_NAME)).thenReturn(null);

        // First facet does not match COMPETENCY_FACET_NAME (false branch of the name check);
        // second facet matches but has an empty VALUES list (false branch of the empty check),
        // so competencyMap ends up empty.
        Map<String, Object> unrelatedFacet = new HashMap<>();
        unrelatedFacet.put(Constants.NAME, "unrelatedFacet");
        unrelatedFacet.put(Constants.VALUES, Collections.singletonList(new HashMap<>()));

        Map<String, Object> emptyCompetencyFacet = new HashMap<>();
        emptyCompetencyFacet.put(Constants.NAME, Constants.COMPETENCY_FACET_NAME);
        emptyCompetencyFacet.put(Constants.VALUES, new ArrayList<>());

        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.FACETS, Arrays.asList(unrelatedFacet, emptyCompetencyFacet));
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, searchResult);

        // Frac response entry whose name will never be found in the (empty) competencyMap,
        // covering the false branch of "competencyMap.containsKey(compName)".
        Map<String, Object> respObj = new HashMap<>();
        respObj.put(Constants.NAME, "nomatch");
        Map<String, Object> fracSearchRes = new HashMap<>();
        fracSearchRes.put(Constants.RESPONSE_DATA, Collections.singletonList(respObj));

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes)
                .thenReturn(fracSearchRes);

        Collection<CompetencyInfo> result = service.getCompetencyDetails("token");

        assertTrue(result.isEmpty());
    }

    @Test
    void getCompetencyDetails_duplicateTypeAndArea_andEmptyAreaType() throws Exception {
        when(redisCacheMgr.getCache(Constants.COMPETENCY_CACHE_NAME)).thenReturn(null);

        Map<String, Object> compositeSearchRes = compositeSearchResponseWithThreeCompetencyFacets();
        Map<String, Object> fracSearchRes = fracSearchResponseForThreeCompetencies();

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes)
                .thenReturn(fracSearchRes);

        Collection<CompetencyInfo> result = service.getCompetencyDetails("token");

        assertEquals(3, result.size());
    }

    private Map<String, Object> compositeSearchResponseWithThreeCompetencyFacets() {
        Map<String, Object> fv1 = new HashMap<>();
        fv1.put(Constants.NAME, "comm1");
        fv1.put(Constants.COUNT, 1);
        Map<String, Object> fv2 = new HashMap<>();
        fv2.put(Constants.NAME, "comm2");
        fv2.put(Constants.COUNT, 2);
        Map<String, Object> fv3 = new HashMap<>();
        fv3.put(Constants.NAME, "comm3");
        fv3.put(Constants.COUNT, 3);

        Map<String, Object> facet = new HashMap<>();
        facet.put(Constants.NAME, Constants.COMPETENCY_FACET_NAME);
        facet.put(Constants.VALUES, Arrays.asList(fv1, fv2, fv3));

        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.FACETS, Collections.singletonList(facet));

        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, searchResult);
        return compositeSearchRes;
    }

    private Map<String, Object> fracSearchResponseForThreeCompetencies() {
        // comm1 and comm2 share the same type/area, exercising the "containsKey == true"
        // branch of comInfoByType/comInfoByArea for the second one; comm3 has blank
        // type/area, exercising the false branches of the "isEmpty" checks.
        Map<String, String> sharedProps = new HashMap<>();
        sharedProps.put(Constants.COMPETENCY_AREA, "area1");
        sharedProps.put(Constants.COMPETENCY_TYPE, "type1");

        Map<String, Object> respObj1 = new HashMap<>();
        respObj1.put(Constants.NAME, "comm1");
        respObj1.put(Constants.ADDITIONAL_PROPERTIES, sharedProps);
        respObj1.put(Constants.DESCRIPTION, "d1");
        respObj1.put(Constants.ID, "id1");
        respObj1.put(Constants.SOURCE, "src");
        respObj1.put(Constants.STATUS, "Verified");

        Map<String, Object> respObj2 = new HashMap<>();
        respObj2.put(Constants.NAME, "comm2");
        respObj2.put(Constants.ADDITIONAL_PROPERTIES, sharedProps);
        respObj2.put(Constants.DESCRIPTION, "d2");
        respObj2.put(Constants.ID, "id2");
        respObj2.put(Constants.SOURCE, "src");
        respObj2.put(Constants.STATUS, "Verified");

        Map<String, String> blankProps = new HashMap<>();
        blankProps.put(Constants.COMPETENCY_AREA, "");
        blankProps.put(Constants.COMPETENCY_TYPE, "");

        Map<String, Object> respObj3 = new HashMap<>();
        respObj3.put(Constants.NAME, "comm3");
        respObj3.put(Constants.ADDITIONAL_PROPERTIES, blankProps);
        respObj3.put(Constants.DESCRIPTION, "d3");
        respObj3.put(Constants.ID, "id3");
        respObj3.put(Constants.SOURCE, "src");
        respObj3.put(Constants.STATUS, "Verified");

        Map<String, Object> fracSearchRes = new HashMap<>();
        fracSearchRes.put(Constants.RESPONSE_DATA, Arrays.asList(respObj1, respObj2, respObj3));
        return fracSearchRes;
    }

    @Test
    void getProviderDetails_unmatchedFacetNameAndEmptyValues_throwsOnEmptyOrgResponses() {
        when(redisCacheMgr.getCache(Constants.PROVIDER_CACHE_NAME)).thenReturn(null);

        // First facet name doesn't match SOURCE (false branch); second matches SOURCE but
        // has an empty VALUES list (false branch), so providerMap ends up empty, the batch
        // loop never runs, and allOrgResponses stays empty -> hits the "allOrgResponses
        // empty" else branch (previously fully-uncovered lines).
        Map<String, Object> unrelatedFacet = new HashMap<>();
        unrelatedFacet.put(Constants.NAME, "unrelatedFacet");
        unrelatedFacet.put(Constants.VALUES, Collections.singletonList(new HashMap<>()));

        Map<String, Object> emptySourceFacet = new HashMap<>();
        emptySourceFacet.put(Constants.NAME, Constants.SOURCE);
        emptySourceFacet.put(Constants.VALUES, new ArrayList<>());

        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.FACETS, Arrays.asList(unrelatedFacet, emptySourceFacet));
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, searchResult);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes);

        Exception ex = assertThrows(Exception.class, () -> service.getProviderDetails("token"));
        assertTrue(ex.getMessage().contains("Failed to get competency info"));
    }

    @Test
    void getProviderDetails_orgChannelNotInProviderMap_skipsUpdate() throws Exception {
        when(redisCacheMgr.getCache(Constants.PROVIDER_CACHE_NAME)).thenReturn(null);

        Map<String, Object> compositeSearchRes = compositeSearchResponseWithTwoProviderFacets();
        // Returned channel "org3" is not a key of providerMap (which only has org1/org2),
        // so providerMap.containsKey(channelName) is false and the update is skipped.
        Map<String, Object> orgSearchRes = orgSearchResponse("org3");

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes)
                .thenReturn(orgSearchRes);

        Collection<ProviderInfo> result = service.getProviderDetails("token");

        assertEquals(2, result.size());
        for (ProviderInfo info : result) {
            assertNull(info.getDescription());
        }
    }

    @Test
    void listPositions_designationFracResponseEmpty_setsInternalServerError() {
        when(redisCacheMgr.getCache(Constants.POSITIONS_CACHE_NAME)).thenReturn(null);
        Map<String, Object> fracSearchRes = new HashMap<>();
        fracSearchRes.put(Constants.RESPONSE_DATA, new ArrayList<>());
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(fracSearchRes);

        FracApiResponse response = service.listPositions("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR.value(), response.getStatusInfo().getStatusCode());
        assertEquals("Failed to get position info from FRAC API.", response.getStatusInfo().getErrorMessage());
    }

    @Test
    void listPositions_designationDuplicateAndNewNames_dedupesCorrectly() {
        when(redisCacheMgr.getCache(Constants.POSITIONS_CACHE_NAME)).thenReturn(null);

        // "ACCOUNT SUPERINTENDENT" already exists in positionMasterList.json, so the
        // "positionNameList.contains(name)" check is true for it (skip-add branch), while
        // the second entry is new and is added (add branch).
        Map<String, Object> duplicateRespObj = new HashMap<>();
        duplicateRespObj.put(Constants.ID, "dup-id");
        duplicateRespObj.put(Constants.NAME, "ACCOUNT SUPERINTENDENT");
        duplicateRespObj.put(Constants.DESCRIPTION, "duplicate position");

        Map<String, Object> newRespObj = new HashMap<>();
        newRespObj.put(Constants.ID, "new-id");
        newRespObj.put(Constants.NAME, "ZZZ_TEST_POSITION_NEW_UNIQUE");
        newRespObj.put(Constants.DESCRIPTION, "brand new position");

        Map<String, Object> fracSearchRes = new HashMap<>();
        fracSearchRes.put(Constants.RESPONSE_DATA, Arrays.asList(duplicateRespObj, newRespObj));
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(fracSearchRes);

        FracApiResponse response = service.listPositions("token");

        assertEquals(HttpStatus.OK.value(), response.getStatusInfo().getStatusCode());
        long duplicateCount = response.getResponseData().stream()
                .filter(p -> "ACCOUNT SUPERINTENDENT".equals(p.getName()))
                .count();
        assertEquals(1, duplicateCount);
        long newCount = response.getResponseData().stream()
                .filter(p -> "ZZZ_TEST_POSITION_NEW_UNIQUE".equals(p.getName()))
                .count();
        assertEquals(1, newCount);
    }

    @Test
    void listCompetencyDetails_nullOrEmptyIdentifiers_returnsEmptyMap() throws Exception {
        java.lang.reflect.Method method =
                SearchByService.class.getDeclaredMethod("listCompetencyDetails", List.class);
        method.setAccessible(true);

        @SuppressWarnings("unchecked")
        Map<String, Object> resultForNull = (Map<String, Object>) method.invoke(service, (Object) null);
        @SuppressWarnings("unchecked")
        Map<String, Object> resultForEmpty = (Map<String, Object>) method.invoke(service, new ArrayList<String>());

        assertTrue(resultForNull.isEmpty());
        assertTrue(resultForEmpty.isEmpty());
    }

    @Test
    void listCompetenciesByOrg_largeIdentifierList_firstChunkMissingContent_secondChunkHasContent() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 25; i++) {
            if (i > 0) sb.append(",");
            sb.append("course").append(i);
        }
        when(redisCacheMgr.hget(anyString(), any(Integer.class), anyString()))
                .thenReturn(Collections.singletonList(sb.toString()));

        // First chunk's response has a RESULT map but no CONTENT key (content == null),
        // covering the false branch of "if (content != null)"; the second chunk has a
        // normal response so the loop completes successfully.
        Map<String, Object> resultWithoutContent = new HashMap<>();
        Map<String, Object> chunkResponseWithoutContent = new HashMap<>();
        chunkResponseWithoutContent.put(Constants.RESULT, resultWithoutContent);

        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.CONTENT, Collections.singletonList(new HashMap<>()));
        Map<String, Object> normalChunkResponse = new HashMap<>();
        normalChunkResponse.put(Constants.RESULT, resultMap);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(chunkResponseWithoutContent, normalChunkResponse);

        SBApiResponse response = service.listCompetenciesByOrg("org1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void listCompetenciesByOrg_largeIdentifierList_allChunksInvalid_returnsEmptyAndFails() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 25; i++) {
            if (i > 0) sb.append(",");
            sb.append("course").append(i);
        }
        when(redisCacheMgr.hget(anyString(), any(Integer.class), anyString()))
                .thenReturn(Collections.singletonList(sb.toString()));

        // First chunk response is null (covers "chunkResponse != null" == false); second
        // chunk response lacks the RESULT key (covers "containsKey(RESULT)" == false).
        // compositeSearchRes therefore stays null for the whole method, exercising the
        // false branches of "if (compositeSearchRes != null)" and the final ternary.
        Map<String, Object> chunkResponseWithoutResult = new HashMap<>();

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn((Map<String, Object>) null, chunkResponseWithoutResult);

        SBApiResponse response = service.listCompetenciesByOrg("org1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("Competency map is empty", response.getParams().getErrmsg());
    }

    @Test
    void getCompetencyDetailsV2_compositeSearchResultNull_returnsInternalServerError() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(null);

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals("Composite search result is null or missing.", response.getParams().getErrmsg());
    }

    @Test
    void getCompetencyDetailsV2_frameworkResultNull_returnsInternalServerError() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(v2CompositeSearchResponse());
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(null);

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals("Framework read result is null or missing.", response.getParams().getErrmsg());
    }

    @Test
    void getCompetencyDetailsV2_facetsPresentButCategoriesEmpty_returnsInternalServerError() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(v2CompositeSearchResponse());

        Map<String, Object> frameworkMap = new HashMap<>();
        frameworkMap.put(Constants.CATEGORIES, new ArrayList<>());
        Map<String, Object> fwResult = new HashMap<>();
        fwResult.put(Constants.FRAMEWORK, frameworkMap);
        Map<String, Object> frameworkRes = new HashMap<>();
        frameworkRes.put(Constants.RESULT, fwResult);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(frameworkRes);

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals("Facets or Framework categories are empty.", response.getParams().getErrmsg());
    }

    @Test
    void getCompetencyDetailsV2_areaNotInFrameworkTerms_skipsArea() {
        Map<String, Object> areaFacetValue = new HashMap<>();
        areaFacetValue.put(Constants.NAME, "NotInFramework");
        areaFacetValue.put(Constants.COUNT, 2);
        Map<String, Object> areaFacet = new HashMap<>();
        areaFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_AREA_NAME);
        areaFacet.put(Constants.VALUES, Collections.singletonList(areaFacetValue));

        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.FACETS, Collections.singletonList(areaFacet));
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, searchResult);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(compositeSearchRes);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(v2FrameworkResponse());

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> content = (List<?>) response.getResult().get(Constants.CONTENT);
        assertNotNull(content);
        assertTrue(content.isEmpty());
    }

    @Test
    void getCompetencyDetailsV2_areaAdditionalPropertiesMissing_usesEmptyDisplayName() {
        Map<String, Object> compositeSearchRes = v2CompositeSearchResponse();

        // Area term lacks ADDITIONAL_PROPERTIES entirely (get() returns null), forcing
        // buildAreaMap's instanceof check to take its false branch and default to "".
        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "AreaOne");
        areaTerm.put(Constants.REFID, "ref-area");
        areaTerm.put(Constants.IDENTIFIER, "id-area");
        areaTerm.put(Constants.DESCRIPTION, "area desc");
        areaTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());

        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put(Constants.NAME, Constants.COMPETENCYAREA);
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));

        Map<String, Object> frameworkMap = new HashMap<>();
        frameworkMap.put(Constants.CATEGORIES, Collections.singletonList(areaCategory));
        Map<String, Object> fwResult = new HashMap<>();
        fwResult.put(Constants.FRAMEWORK, frameworkMap);
        Map<String, Object> frameworkRes = new HashMap<>();
        frameworkRes.put(Constants.RESULT, fwResult);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(compositeSearchRes);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(frameworkRes);

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> content = (List<?>) response.getResult().get(Constants.CONTENT);
        assertNotNull(content);
        assertEquals(1, content.size());
        Map<?, ?> areaMap = (Map<?, ?>) content.get(0);
        assertEquals("", areaMap.get(Constants.DISPLAY_NAME));
    }

    @Test
    void getCompetencyDetailsV2_areaThemesNull_skipsThemeLoop() {
        Map<String, Object> compositeSearchRes = v2CompositeSearchResponse();

        Map<String, String> addlProps = new HashMap<>();
        addlProps.put(Constants.DISPLAY_NAME, "Area Display");

        // No ASSOCIATIONS key at all -> areaTerm.get(ASSOCIATIONS) is null, exercising the
        // false branch of "if (themes != null)" inside buildAreaMap.
        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "AreaOne");
        areaTerm.put(Constants.REFID, "ref-area");
        areaTerm.put(Constants.IDENTIFIER, "id-area");
        areaTerm.put(Constants.DESCRIPTION, "area desc");
        areaTerm.put(Constants.ADDITIONAL_PROPERTIES, addlProps);

        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put(Constants.NAME, Constants.COMPETENCYAREA);
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));

        Map<String, Object> frameworkMap = new HashMap<>();
        frameworkMap.put(Constants.CATEGORIES, Collections.singletonList(areaCategory));
        Map<String, Object> fwResult = new HashMap<>();
        fwResult.put(Constants.FRAMEWORK, frameworkMap);
        Map<String, Object> frameworkRes = new HashMap<>();
        frameworkRes.put(Constants.RESULT, fwResult);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(compositeSearchRes);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(frameworkRes);

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> content = (List<?>) response.getResult().get(Constants.CONTENT);
        Map<?, ?> areaMap = (Map<?, ?>) content.get(0);
        List<?> children = (List<?>) areaMap.get(Constants.CHILDREN);
        assertTrue(children.isEmpty());
    }

    @Test
    void getCompetencyDetailsV2_themeNotInFrameworkTerms_skipsTheme() {
        Map<String, Object> compositeSearchRes = v2CompositeSearchResponse();

        Map<String, String> addlProps = new HashMap<>();
        addlProps.put(Constants.DISPLAY_NAME, "Area Display");

        // Theme association name ("UnknownTheme") is not present among the framework's
        // THEME terms, exercising the false branch of
        // "competencyThemeTerms.containsKey(themeName)". The framework also has no THEME
        // category at all, so extractFrameworkTerms' for-loop runs to completion without
        // ever hitting its "break", covering that loop-exhaustion branch too.
        Map<String, Object> themeAssoc = new HashMap<>();
        themeAssoc.put(Constants.NAME, "UnknownTheme");

        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "AreaOne");
        areaTerm.put(Constants.REFID, "ref-area");
        areaTerm.put(Constants.IDENTIFIER, "id-area");
        areaTerm.put(Constants.DESCRIPTION, "area desc");
        areaTerm.put(Constants.ADDITIONAL_PROPERTIES, addlProps);
        areaTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(themeAssoc));

        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put(Constants.NAME, Constants.COMPETENCYAREA);
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));

        Map<String, Object> frameworkMap = new HashMap<>();
        frameworkMap.put(Constants.CATEGORIES, Collections.singletonList(areaCategory));
        Map<String, Object> fwResult = new HashMap<>();
        fwResult.put(Constants.FRAMEWORK, frameworkMap);
        Map<String, Object> frameworkRes = new HashMap<>();
        frameworkRes.put(Constants.RESULT, fwResult);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(compositeSearchRes);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(frameworkRes);

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> content = (List<?>) response.getResult().get(Constants.CONTENT);
        Map<?, ?> areaMap = (Map<?, ?>) content.get(0);
        List<?> children = (List<?>) areaMap.get(Constants.CHILDREN);
        assertTrue(children.isEmpty());
    }

    @Test
    void getCompetencyDetailsV2_themeFacetMissingAndNoAdditionalPropertiesAndNoSubThemes() {
        Map<String, Object> areaFacetValue = new HashMap<>();
        areaFacetValue.put(Constants.NAME, "AreaOne");
        areaFacetValue.put(Constants.COUNT, 5);
        Map<String, Object> areaFacet = new HashMap<>();
        areaFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_AREA_NAME);
        areaFacet.put(Constants.VALUES, Collections.singletonList(areaFacetValue));

        // Theme facet exists but has no value matching "ThemeOne", so findFacetByName
        // returns null for the theme and themeCount defaults to 0.
        Map<String, Object> themeFacetValue = new HashMap<>();
        themeFacetValue.put(Constants.NAME, "SomeOtherTheme");
        themeFacetValue.put(Constants.COUNT, 9);
        Map<String, Object> themeFacet = new HashMap<>();
        themeFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_THEME_NAME);
        themeFacet.put(Constants.VALUES, Collections.singletonList(themeFacetValue));

        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.FACETS, Arrays.asList(areaFacet, themeFacet));
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, searchResult);

        Map<String, String> areaAddlProps = new HashMap<>();
        areaAddlProps.put(Constants.DISPLAY_NAME, "Area Display");

        Map<String, Object> themeAssoc = new HashMap<>();
        themeAssoc.put(Constants.NAME, "ThemeOne");

        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "AreaOne");
        areaTerm.put(Constants.REFID, "ref-area");
        areaTerm.put(Constants.IDENTIFIER, "id-area");
        areaTerm.put(Constants.DESCRIPTION, "area desc");
        areaTerm.put(Constants.ADDITIONAL_PROPERTIES, areaAddlProps);
        areaTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(themeAssoc));

        // Theme term intentionally has no ADDITIONAL_PROPERTIES (covers the instanceof
        // false branch) and no ASSOCIATIONS (covers the "subThemes != null" false branch).
        Map<String, Object> themeTerm = new HashMap<>();
        themeTerm.put(Constants.NAME, "ThemeOne");
        themeTerm.put(Constants.REFID, "ref-theme");
        themeTerm.put(Constants.IDENTIFIER, "id-theme");
        themeTerm.put(Constants.DESCRIPTION, "theme desc");

        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put(Constants.NAME, Constants.COMPETENCYAREA);
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));

        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put(Constants.NAME, Constants.THEME);
        themeCategory.put(Constants.TERMS, Collections.singletonList(themeTerm));

        Map<String, Object> frameworkMap = new HashMap<>();
        frameworkMap.put(Constants.CATEGORIES, Arrays.asList(areaCategory, themeCategory));
        Map<String, Object> fwResult = new HashMap<>();
        fwResult.put(Constants.FRAMEWORK, frameworkMap);
        Map<String, Object> frameworkRes = new HashMap<>();
        frameworkRes.put(Constants.RESULT, fwResult);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(compositeSearchRes);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(frameworkRes);

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> content = (List<?>) response.getResult().get(Constants.CONTENT);
        Map<?, ?> areaMap = (Map<?, ?>) content.get(0);
        List<?> themeList = (List<?>) areaMap.get(Constants.CHILDREN);
        assertEquals(1, themeList.size());
        Map<?, ?> themeMap = (Map<?, ?>) themeList.get(0);
        assertEquals(0, themeMap.get(Constants.COUNT));
        assertEquals("", themeMap.get(Constants.DISPLAY_NAME));
        List<?> subThemeList = (List<?>) themeMap.get(Constants.CHILDREN);
        assertTrue(subThemeList.isEmpty());
    }

    @Test
    void getCompetencyDetailsV2_subThemeNotInFrameworkAndAdditionalPropertiesMissing() {
        Map<String, Object> areaFacetValue = new HashMap<>();
        areaFacetValue.put(Constants.NAME, "AreaOne");
        areaFacetValue.put(Constants.COUNT, 5);
        Map<String, Object> areaFacet = new HashMap<>();
        areaFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_AREA_NAME);
        areaFacet.put(Constants.VALUES, Collections.singletonList(areaFacetValue));

        Map<String, Object> themeFacetValue = new HashMap<>();
        themeFacetValue.put(Constants.NAME, "ThemeOne");
        themeFacetValue.put(Constants.COUNT, 3);
        Map<String, Object> themeFacet = new HashMap<>();
        themeFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_THEME_NAME);
        themeFacet.put(Constants.VALUES, Collections.singletonList(themeFacetValue));

        Map<String, Object> subThemeFacetValue = new HashMap<>();
        subThemeFacetValue.put(Constants.NAME, "MatchedSubTheme");
        subThemeFacetValue.put(Constants.COUNT, 4);
        Map<String, Object> subThemeFacet = new HashMap<>();
        subThemeFacet.put(Constants.NAME, Constants.COMPETENCIES_V6_SUB_THEME_NAME);
        subThemeFacet.put(Constants.VALUES, Collections.singletonList(subThemeFacetValue));

        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.FACETS, Arrays.asList(areaFacet, themeFacet, subThemeFacet));
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, searchResult);

        Map<String, String> addlProps = new HashMap<>();
        addlProps.put(Constants.DISPLAY_NAME, "Display");

        Map<String, Object> themeAssoc = new HashMap<>();
        themeAssoc.put(Constants.NAME, "ThemeOne");
        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "AreaOne");
        areaTerm.put(Constants.REFID, "ref-area");
        areaTerm.put(Constants.IDENTIFIER, "id-area");
        areaTerm.put(Constants.DESCRIPTION, "area desc");
        areaTerm.put(Constants.ADDITIONAL_PROPERTIES, addlProps);
        areaTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(themeAssoc));

        // Two sub-theme associations: one not present in the framework's sub-theme terms
        // (covers containsKey == false) and one that is present but lacks
        // ADDITIONAL_PROPERTIES (covers the instanceof-false branch for sub-themes).
        Map<String, Object> unmatchedSubThemeAssoc = new HashMap<>();
        unmatchedSubThemeAssoc.put(Constants.NAME, "UnknownSubTheme");
        Map<String, Object> matchedSubThemeAssoc = new HashMap<>();
        matchedSubThemeAssoc.put(Constants.NAME, "MatchedSubTheme");

        Map<String, Object> themeTerm = new HashMap<>();
        themeTerm.put(Constants.NAME, "ThemeOne");
        themeTerm.put(Constants.REFID, "ref-theme");
        themeTerm.put(Constants.IDENTIFIER, "id-theme");
        themeTerm.put(Constants.DESCRIPTION, "theme desc");
        themeTerm.put(Constants.ADDITIONAL_PROPERTIES, addlProps);
        themeTerm.put(Constants.ASSOCIATIONS, Arrays.asList(unmatchedSubThemeAssoc, matchedSubThemeAssoc));

        Map<String, Object> matchedSubThemeTerm = new HashMap<>();
        matchedSubThemeTerm.put(Constants.NAME, "MatchedSubTheme");
        matchedSubThemeTerm.put(Constants.REFID, "ref-subtheme");
        matchedSubThemeTerm.put(Constants.IDENTIFIER, "id-subtheme");
        matchedSubThemeTerm.put(Constants.DESCRIPTION, "subtheme desc");
        // Deliberately no ADDITIONAL_PROPERTIES.

        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put(Constants.NAME, Constants.COMPETENCYAREA);
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));
        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put(Constants.NAME, Constants.THEME);
        themeCategory.put(Constants.TERMS, Collections.singletonList(themeTerm));
        Map<String, Object> subThemeCategory = new HashMap<>();
        subThemeCategory.put(Constants.NAME, Constants.SUB_THEME);
        subThemeCategory.put(Constants.TERMS, Collections.singletonList(matchedSubThemeTerm));

        Map<String, Object> frameworkMap = new HashMap<>();
        frameworkMap.put(Constants.CATEGORIES, Arrays.asList(areaCategory, themeCategory, subThemeCategory));
        Map<String, Object> fwResult = new HashMap<>();
        fwResult.put(Constants.FRAMEWORK, frameworkMap);
        Map<String, Object> frameworkRes = new HashMap<>();
        frameworkRes.put(Constants.RESULT, fwResult);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(compositeSearchRes);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(frameworkRes);

        SBApiResponse response = service.getCompetencyDetailsV2();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> content = (List<?>) response.getResult().get(Constants.CONTENT);
        Map<?, ?> areaMap = (Map<?, ?>) content.get(0);
        List<?> themeList = (List<?>) areaMap.get(Constants.CHILDREN);
        Map<?, ?> themeMap = (Map<?, ?>) themeList.get(0);
        List<?> subThemeList = (List<?>) themeMap.get(Constants.CHILDREN);

        assertEquals(1, subThemeList.size());
        Map<?, ?> subThemeMap = (Map<?, ?>) subThemeList.get(0);
        assertEquals("matchedsubtheme", subThemeMap.get(Constants.NAME));
        assertEquals("", subThemeMap.get(Constants.DISPLAY_NAME));
        assertEquals(4, subThemeMap.get(Constants.COUNT));
    }
}
