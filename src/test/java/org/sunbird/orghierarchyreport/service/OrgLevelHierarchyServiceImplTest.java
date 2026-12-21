package org.sunbird.orghierarchyreport.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.org.service.ExtendedOrgServiceImpl;
import org.sunbird.orghierarchyreport.entity.MdoChildrenLookupEntity;
import org.sunbird.orghierarchyreport.repository.MdoChildrenLookUpRepository;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrgLevelHierarchyServiceImplTest {

    @Mock
    private MdoChildrenLookUpRepository mdoChildrenLookupRepository;

    @Mock
    private CbExtServerProperties configProperties;

    @Mock
    private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;

    @Mock
    private ExtendedOrgServiceImpl extendedOrgService;

    @Mock
    private RedisCacheMgr redisCacheMgr;

    private OrgLevelHierarchyServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new OrgLevelHierarchyServiceImpl(mdoChildrenLookupRepository, configProperties,
                outboundRequestHandlerService, extendedOrgService, redisCacheMgr, new ObjectMapper());
    }

    private Map<String, Object> buildRequest(Map<String, Object> filters, Integer limit) {
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.FILTERS, filters);
        if (limit != null) {
            requestBody.put(Constants.LIMIT, limit);
        }
        Map<String, Object> root = new HashMap<>();
        root.put(Constants.REQUEST, requestBody);
        return root;
    }

    // ---------- validateSearchRequest branches (via orgExtSearchV3) ----------

    @Test
    void orgExtSearchV3_missingRequestBody_returnsBadRequest() {
        SBApiResponse response = service.orgExtSearchV3(new HashMap<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_REQUEST, response.getParams().getErrmsg());
    }

    @Test
    void orgExtSearchV3_missingFilters_returnsBadRequest() {
        Map<String, Object> requestBody = new HashMap<>();
        Map<String, Object> root = new HashMap<>();
        root.put(Constants.REQUEST, requestBody);

        SBApiResponse response = service.orgExtSearchV3(root);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_REQUEST, response.getParams().getErrmsg());
    }

    @Test
    void orgExtSearchV3_noIdentifierOrOrgNameParentType_returnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put("someOtherFilter", "value");
        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, null));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Need identifier OR orgName and parentType in Filters", response.getParams().getErrmsg());
    }

    @Test
    void orgExtSearchV3_emptyIdentifierList_returnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.IDENTIFIER, new ArrayList<String>());
        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, null));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Identifier list is empty", response.getParams().getErrmsg());
    }

    @Test
    void orgExtSearchV3_blankOrgName_returnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "   ");
        filters.put(Constants.PARENT_TYPE, Collections.singletonList("STATE"));
        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, null));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("OrgName is empty in search request.", response.getParams().getErrmsg());
    }

    @Test
    void orgExtSearchV3_emptyParentTypeList_returnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "SomeOrg");
        filters.put(Constants.PARENT_TYPE, new ArrayList<String>());
        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, null));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("ParentType is empty in search request", response.getParams().getErrmsg());
    }

    @Test
    void orgExtSearchV3_parentTypeListWithEmptyString_returnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "SomeOrg");
        filters.put(Constants.PARENT_TYPE, Collections.singletonList(""));
        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, null));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("ParentType is empty in search request", response.getParams().getErrmsg());
    }

    @Test
    void orgExtSearchV3_parentTypeListWithNonStringElements_returnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "SomeOrg");
        filters.put(Constants.PARENT_TYPE, Collections.singletonList(123));
        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, null));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("ParentType is empty in search request", response.getParams().getErrmsg());
    }

    @Test
    void orgExtSearchV3_blankParentTypeString_returnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "SomeOrg");
        filters.put(Constants.PARENT_TYPE, "   ");
        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, null));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("ParentType is empty in search request", response.getParams().getErrmsg());
    }

    @Test
    void orgExtSearchV3_invalidParentTypeDataType_returnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "SomeOrg");
        filters.put(Constants.PARENT_TYPE, 42);
        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, null));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid data type for ParentType", response.getParams().getErrmsg());
    }

    // ---------- cache hit / parsing branches ----------

    @Test
    void orgExtSearchV3_cacheHitForAllIdentifiers_returnsCachedData() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.IDENTIFIER, Collections.singletonList("org1"));

        when(redisCacheMgr.getCache(Constants.ORG_LEVEL_HIERARCHY_CACHE_KEY + "org1"))
                .thenReturn("[{\"orgName\":\"Cached Org\"}]");

        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, 10));

        assertEquals(1, response.get(Constants.COUNT));
        List<?> cachedList = (List<?>) response.get(Constants.RESPONSE);
        assertEquals(1, cachedList.size());
        verify(mdoChildrenLookupRepository, never()).findAllChildrenByMdoId(anyList());
    }

    @Test
    void orgExtSearchV3_cacheParsingFailure_returnsInternalServerError() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.IDENTIFIER, Collections.singletonList("org1"));

        when(redisCacheMgr.getCache(Constants.ORG_LEVEL_HIERARCHY_CACHE_KEY + "org1"))
                .thenReturn("not-valid-json");

        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, null));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void orgExtSearchV3_cacheMissNoChildrenFound_returnsEmptyResult() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.IDENTIFIER, Collections.singletonList("org1"));

        when(redisCacheMgr.getCache(Constants.ORG_LEVEL_HIERARCHY_CACHE_KEY + "org1")).thenReturn(null);
        when(mdoChildrenLookupRepository.findAllChildrenByMdoId(anyList())).thenReturn(null);

        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, null));

        assertEquals(0, response.get(Constants.COUNT));
        assertEquals(new ArrayList<>(), response.get(Constants.RESPONSE));
        assertEquals("No child org found", response.getParams().getErrmsg());
    }

    @Test
    void orgExtSearchV3_cacheMissChildrenIdBlank_returnsEmptyResult() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.IDENTIFIER, Collections.singletonList("org1"));

        when(redisCacheMgr.getCache(Constants.ORG_LEVEL_HIERARCHY_CACHE_KEY + "org1")).thenReturn(null);
        MdoChildrenLookupEntity entity = new MdoChildrenLookupEntity();
        entity.setMdoId("org1");
        entity.setChildrenId("");
        when(mdoChildrenLookupRepository.findAllChildrenByMdoId(anyList()))
                .thenReturn(Collections.singletonList(entity));

        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, null));

        assertEquals(0, response.get(Constants.COUNT));
    }

    @Test
    void orgExtSearchV3_cacheMissFullSuccess_fetchesMapsAndCaches() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.IDENTIFIER, Collections.singletonList("org1"));
        filters.put(Constants.ORG_NAME, "SomeOrg");
        filters.put(Constants.PARENT_TYPE, Arrays.asList("STATE", "DISTRICT"));

        when(redisCacheMgr.getCache(Constants.ORG_LEVEL_HIERARCHY_CACHE_KEY + "org1")).thenReturn(null);

        MdoChildrenLookupEntity entity = new MdoChildrenLookupEntity();
        entity.setMdoId("org1");
        entity.setChildrenId("child1,child2");
        when(mdoChildrenLookupRepository.findAllChildrenByMdoId(anyList()))
                .thenReturn(Collections.singletonList(entity));

        when(configProperties.getOrgLevelHierarchyESOffset()).thenReturn(0);
        when(configProperties.getOrgLevelHierarchyESLimit()).thenReturn(50);
        when(configProperties.getSbUrl()).thenReturn("http://sb");
        when(configProperties.getSbOrgSearchPath()).thenReturn("/search");
        when(configProperties.getOrgLevelHierarchyCacheKeyTTL()).thenReturn(3600);

        Map<String, Object> childOrg = new HashMap<>();
        childOrg.put(Constants.ORG_NAME, "Child Org");
        childOrg.put(Constants.CHANNEL, "chan1");
        childOrg.put(Constants.SB_ORG_ID, "sbid1");

        Map<String, Object> responseData = new HashMap<>();
        responseData.put(Constants.CONTENT, Collections.singletonList(childOrg));

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, responseData);

        Map<String, Object> orgResponse = new HashMap<>();
        orgResponse.put(Constants.RESULT, result);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any())).thenReturn(orgResponse);

        SBApiResponse response = service.orgExtSearchV3(buildRequest(filters, 20));

        @SuppressWarnings("unchecked")
        Map<String, Object> contentMap = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertNotNull(contentMap);
        assertEquals(1, contentMap.get(Constants.COUNT));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> mappedList = (List<Map<String, Object>>) contentMap.get(Constants.CONTENT);
        assertEquals(1, mappedList.size());
        assertEquals("Child Org", mappedList.get(0).get(Constants.ORG_NAME));
        assertEquals("sbid1", mappedList.get(0).get(Constants.SB_ORG_ID));

        verify(redisCacheMgr).putCache(
                eq(Constants.ORG_LEVEL_HIERARCHY_CACHE_KEY + "org1"),
                any(), anyInt());
    }
}
