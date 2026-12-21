package org.sunbird.org.service;

import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.consumer.KafkaProducer;
import org.sunbird.org.model.OrgHierarchy;
import org.sunbird.org.repository.OrgHierarchyRepository;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExtendedOrgServiceImplTest {

    @Mock private IndexerService indexerService;
    @Mock private CbExtServerProperties serverConfig;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private OutboundRequestHandlerServiceImpl outboundService;
    @Mock private CbExtServerProperties configProperties;
    @Mock private OrgHierarchyRepository orgRepository;
    @Mock private KafkaProducer kafkaProducer;
    @Mock private CassandraOperation cassandraOperation;

    private ExtendedOrgServiceImpl service;

    private static final String SEARCH_URL = "http://sb/search";
    private static final String CREATE_URL = "http://sb/create";

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new ExtendedOrgServiceImpl(indexerService, serverConfig, redisCacheMgr, outboundService,
                configProperties, orgRepository, kafkaProducer, cassandraOperation);
        setField("kafkaTopicCreateHierarchyFramework", "org-hierarchy-topic");

        when(configProperties.getSbUrl()).thenReturn("http://sb");
        when(configProperties.getSbOrgSearchPath()).thenReturn("/search");
        when(configProperties.getLmsOrgCreatePath()).thenReturn("/create");
        when(configProperties.getOrgSearchResponseDefaultLimit()).thenReturn(20);
        when(configProperties.getOrgChannelDelimitter()).thenReturn(".");
        when(configProperties.getMapIdCounterEnabled()).thenReturn("NO");
        when(configProperties.getUpdateOrgPath()).thenReturn("/update");
        when(configProperties.getOrgUpdatableFields()).thenReturn(Arrays.asList("orgName", "description"));
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = ExtendedOrgServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    // ---------- helpers to build outbound API responses ----------

    private Map<String, Object> checkOrgExistResponse(int count, String identifier) {
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.IDENTIFIER, identifier);
        Map<String, Object> searchResponse = new HashMap<>();
        searchResponse.put(Constants.COUNT, count);
        searchResponse.put(Constants.CONTENT, Collections.singletonList(content));
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, searchResponse);
        Map<String, Object> api = new HashMap<>();
        api.put(Constants.RESPONSE_CODE, Constants.OK);
        api.put(Constants.RESULT, result);
        return api;
    }

    private Map<String, Object> createOrgSunbirdResponse(String orgId) {
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.ORGANIZATION_ID, orgId);
        Map<String, Object> api = new HashMap<>();
        api.put(Constants.RESPONSE_CODE, Constants.OK);
        api.put(Constants.RESULT, result);
        return api;
    }

    private Map<String, Object> failedApiResponse(String errMsg) {
        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, errMsg);
        Map<String, Object> api = new HashMap<>();
        api.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        api.put(Constants.PARAMS, params);
        return api;
    }

    private Map<String, Object> validCreateOrgRequest() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Test Dept");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "S_1");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "testchannel");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);
        return request;
    }

    // ---------- createOrg ----------

    @Test
    void createOrg_emptyRequestReturnsBadRequest() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void createOrg_newOrgSuccessPushesKafka() {
        Map<String, Object> request = validCreateOrgRequest();

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_1"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_1", response.getResult().get(Constants.ORGANIZATION_ID));
        assertEquals(Constants.SUCCESS, response.getResult().get(Constants.RESPONSE));
        verify(kafkaProducer, times(1)).push(anyString(), any());
        verify(orgRepository, times(1)).save(any(OrgHierarchy.class));
    }

    @Test
    void createOrg_duplicateAtL1ReturnsBadRequest() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Test State");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.STATE);
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.STATE);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "statechannel");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(1, "EXISTING_ORG_ID"));

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void createOrg_existingChannelBlankSbOrgIdUpdatesRecord() {
        Map<String, Object> request = validCreateOrgRequest();

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(1, "EXISTING_ORG_ID"));
        OrgHierarchy existing = new OrgHierarchy();
        existing.setSbOrgId("");
        existing.setParentMapId("S_1");
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(existing);
        when(orgRepository.findByMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createOrg(request, "token");

        verify(orgRepository, times(1)).save(existing);
        assertEquals("EXISTING_ORG_ID", existing.getSbOrgId());
        assertNull(response.getResult().get(Constants.ORGANIZATION_ID));
    }

    @Test
    void createOrg_sunbirdCreationFailureReturnsInternalServerError() {
        Map<String, Object> request = validCreateOrgRequest();

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(failedApiResponse("downstream failure"));

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void createOrg_exceptionReturnsInternalServerError() {
        Map<String, Object> request = validCreateOrgRequest();

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenThrow(new RuntimeException("downstream down"));

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- listOrg ----------

    @Test
    void listOrg_nullParentDefaultsToSpvWithResults() {
        List<OrgHierarchy> list = Collections.singletonList(new OrgHierarchy());
        when(orgRepository.findAllByParentMapId(Constants.SPV)).thenReturn(list);

        SBApiResponse response = service.listOrg(null);

        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(1, result.get(Constants.COUNT));
    }

    @Test
    void listOrg_stateTypeUsesFindAllBySbOrgType() {
        List<OrgHierarchy> list = Arrays.asList(new OrgHierarchy(), new OrgHierarchy());
        when(orgRepository.findAllBySbOrgType(Constants.STATE)).thenReturn(list);

        SBApiResponse response = service.listOrg(Constants.STATE);

        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(2, result.get(Constants.COUNT));
    }

    @Test
    void listOrg_emptyListSetsErrorMessage() {
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.listOrg("someParent");

        assertNotNull(response.getParams().getErrmsg());
    }

    // ---------- orgExtSearch ----------

    @Test
    void orgExtSearch_missingFiltersReturnsBadRequest() throws Exception {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.orgExtSearch(request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void orgExtSearch_successWithResults() throws Exception {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.SB_ROOT_ORG_ID, "rootOrg1");
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        requestData.put(Constants.LIMIT, 10);
        requestData.put(Constants.OFFSET, 0);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        Page<String> page = new PageImpl<>(Collections.singletonList("org1"));
        when(orgRepository.findAllBySbRootOrgId(eq("rootOrg1"), any())).thenReturn(page);

        Map<String, Object> innerResponse = new HashMap<>();
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, innerResponse);
        Map<String, Object> api = new HashMap<>();
        api.put(Constants.RESPONSE_CODE, Constants.OK);
        api.put(Constants.RESULT, result);
        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap())).thenReturn(api);

        SBApiResponse response = service.orgExtSearch(request);

        Map<String, Object> responseResult = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(1L, responseResult.get(Constants.COUNT));
    }

    @Test
    void orgExtSearch_emptyOrgListReturnsZeroCount() throws Exception {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.SB_ROOT_ORG_ID, "rootOrg1");
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        Page<String> page = new PageImpl<>(new ArrayList<>());
        when(orgRepository.findAllBySbRootOrgId(eq("rootOrg1"), any())).thenReturn(page);

        SBApiResponse response = service.orgExtSearch(request);

        Map<String, Object> responseResult = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(0, responseResult.get(Constants.COUNT));
    }

    @Test
    void orgExtSearch_exceptionReturnsInternalServerError() throws Exception {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.SB_ROOT_ORG_ID, "rootOrg1");
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(orgRepository.findAllBySbRootOrgId(anyString(), any())).thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.orgExtSearch(request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- createOrgForUserRegistration ----------

    @Test
    void createOrgForUserRegistration_invalidRequestReturnsBadRequest() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.createOrgForUserRegistration(request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void createOrgForUserRegistration_newOrgSuccess() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.CHANNEL, "regchannel");
        requestData.put(Constants.ORG_NAME, "Reg Org");
        requestData.put(Constants.MAP_ID, "M_1");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.DEPARTMENT);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_2"));
        OrgHierarchy existing = new OrgHierarchy();
        existing.setSbOrgId("");
        existing.setParentMapId("S_1");
        when(orgRepository.findByChannel(anyString())).thenReturn(existing);
        when(orgRepository.findByMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createOrgForUserRegistration(request);

        assertEquals("SB_ORG_2", response.getResult().get(Constants.ORGANIZATION_ID));
        verify(orgRepository, times(1)).save(existing);
    }

    @Test
    void createOrgForUserRegistration_failureReturnsInternalServerError() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.CHANNEL, "regchannel2");
        requestData.put(Constants.ORG_NAME, "Reg Org2");
        requestData.put(Constants.MAP_ID, "M_2");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.DEPARTMENT);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(failedApiResponse("failure"));

        SBApiResponse response = service.createOrgForUserRegistration(request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- orgExtSearchV2 ----------

    @Test
    void orgExtSearchV2_invalidRequestReturnsBadRequest() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.orgExtSearchV2(request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void orgExtSearchV2_searchByIdentifier() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.IDENTIFIER, Collections.singletonList("SB_ORG_1"));
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy org = new OrgHierarchy("Org1", "chan1", "M_1", Constants.SPV);
        when(orgRepository.findAllBySbOrgId(any())).thenReturn(Collections.singletonList(org));

        SBApiResponse response = service.orgExtSearchV2(request);

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void orgExtSearchV2_searchByOrgNameAndParentTypeWithLimitTruncation() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "Org");
        filters.put(Constants.PARENT_TYPE, Constants.STATE);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        requestData.put(Constants.LIMIT, 1);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy org1 = new OrgHierarchy("Org1", "chan1", "M_1", "S_1");
        org1.setL1MapId("S_1");
        OrgHierarchy org2 = new OrgHierarchy("Org2", "chan2", "M_2", "S_1");
        org2.setL1MapId("S_1");
        OrgHierarchy parentState = new OrgHierarchy("StateOrg", "chan3", "S_1", Constants.SPV);
        parentState.setSbOrgType(Constants.STATE);

        when(orgRepository.searchOrgWithHierarchy("Org")).thenReturn(Arrays.asList(org1, org2));
        when(orgRepository.searchOrgForL1MapId(any())).thenReturn(Collections.singletonList(parentState));

        SBApiResponse response = service.orgExtSearchV2(request);

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void orgExtSearchV2_exceptionIsSwallowedAndResponseReturned() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.IDENTIFIER, Collections.singletonList("SB_ORG_1"));
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(orgRepository.findAllBySbOrgId(any())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.orgExtSearchV2(request);

        assertNotNull(response);
    }

    // ---------- listAllOrg ----------

    @Test
    void listAllOrg_nullParentDefaultsToSpv() {
        when(orgRepository.findAllOrgByParentMapId(Constants.SPV)).thenReturn(Collections.singletonList(new OrgHierarchy()));

        SBApiResponse response = service.listAllOrg(null);

        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(1, result.get(Constants.COUNT));
    }

    @Test
    void listAllOrg_emptyListSetsErrorMessage() {
        when(orgRepository.findAllOrgByParentMapId(anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.listAllOrg("someParent");

        assertNotNull(response.getParams().getErrmsg());
    }

    // ---------- update ----------

    @Test
    void update_missingOrgIdReturnsBadRequest() {
        Map<String, Object> request = new HashMap<>();

        SBApiResponse response = service.update(request, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void update_boardSubTypeSuccess() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.ORG_ID, "ORG1");
        request.put(Constants.ORG_NAME, "New Name");

        OrgHierarchy boardOrg = new OrgHierarchy();
        boardOrg.setSbOrgSubType(Constants.BOARD);
        when(orgRepository.findAllBySbOrgId(Collections.singletonList("ORG1"))).thenReturn(Collections.singletonList(boardOrg));

        Map<String, Object> updateApiResponse = new HashMap<>();
        updateApiResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(updateApiResponse);

        SBApiResponse response = service.update(request, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(orgRepository, times(1)).updateOrgNameBySbOrgId("ORG1", "New Name");
    }

    @Test
    void update_boardSubTypeFailureReturnsInternalServerError() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.ORG_ID, "ORG1");
        request.put(Constants.ORG_NAME, "New Name");

        OrgHierarchy boardOrg = new OrgHierarchy();
        boardOrg.setSbOrgSubType(Constants.BOARD);
        when(orgRepository.findAllBySbOrgId(Collections.singletonList("ORG1"))).thenReturn(Collections.singletonList(boardOrg));

        when(outboundService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(new HashMap<>());

        SBApiResponse response = service.update(request, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void update_nonBoardSubTypeReturnsInformationalOk() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.ORG_ID, "ORG2");
        request.put(Constants.ORG_NAME, "Dept Name");

        OrgHierarchy deptOrg = new OrgHierarchy();
        deptOrg.setSbOrgSubType(Constants.DEPARTMENT);
        when(orgRepository.findAllBySbOrgId(Collections.singletonList("ORG2"))).thenReturn(Collections.singletonList(deptOrg));

        SBApiResponse response = service.update(request, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.OK, response.getParams().getStatus());
        verify(orgRepository, never()).updateOrgNameBySbOrgId(anyString(), anyString());
    }

    // ---------- updateV2 ----------

    @Test
    void updateV2_missingOrgIdReturnsBadRequest() {
        Map<String, Object> request = new HashMap<>();

        SBApiResponse response = service.updateV2(request, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateV2_disallowedFieldReturnsBadRequest() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.ORG_ID, "ORG1");
        request.put("notAllowedField", "value");

        SBApiResponse response = service.updateV2(request, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateV2_successUpdatesOrgNameAndDetails() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.ORG_ID, "ORG1");
        request.put(Constants.ORG_NAME, "Updated Name");

        Map<String, Object> updateApiResponse = new HashMap<>();
        updateApiResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(updateApiResponse);

        SBApiResponse response = service.updateV2(request, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(orgRepository, times(1)).updateOrgNameBySbOrgId("ORG1", "Updated Name");
    }

    @Test
    void updateV2_failureReturnsInternalServerError() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.ORG_ID, "ORG1");

        when(outboundService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(new HashMap<>());

        SBApiResponse response = service.updateV2(request, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void updateV2_nonOkResponseCodeReturnsInternalServerError() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.ORG_ID, "ORG1");

        Map<String, Object> updateApiResponse = new HashMap<>();
        updateApiResponse.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(updateApiResponse);

        SBApiResponse response = service.updateV2(request, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- getNodalOfficer ----------

    @Test
    void getNodalOfficer_blankOrgIdReturnsBadRequest() {
        SBApiResponse response = service.getNodalOfficer("");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getNodalOfficer_cachedResponseReturnsSuccess() {
        when(redisCacheMgr.getCache(anyString())).thenReturn("[]");

        SBApiResponse response = service.getNodalOfficer("ORG1");

        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void getNodalOfficer_noCacheEmptySearchResultIsSuccess() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(serverConfig.getUserSearchLimit()).thenReturn(10);
        when(serverConfig.getSbEsUserProfileIndex()).thenReturn("user-index");
        when(serverConfig.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(null);

        SBApiResponse response = service.getNodalOfficer("ORG1");

        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void getNodalOfficer_exceptionReturnsInternalServerError() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(serverConfig.getUserSearchLimit()).thenReturn(10);
        when(serverConfig.getSbEsUserProfileIndex()).thenReturn("user-index");
        when(serverConfig.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenThrow(new RuntimeException("es down"));

        SBApiResponse response = service.getNodalOfficer("ORG1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void getNodalOfficer_withSearchHitsBuildsLeaderListAndCachesResult() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(serverConfig.getUserSearchLimit()).thenReturn(10);
        when(serverConfig.getSbEsUserProfileIndex()).thenReturn("user-index");
        when(serverConfig.getEsProfileIndexType()).thenReturn("_doc");

        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.FIRST_NAME_LOWER_CASE, "John");
        personalDetails.put(Constants.PRIMARY_EMAIL, "john.doe@test.com");
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);
        profileDetails.put(Constants.MINISTRY_OR_STATE_ORG_NAME, "MinistryX");
        Map<String, Object> source = new HashMap<>();
        source.put(Constants.ROOT_ORG_NAME, "OrgX");
        source.put(Constants.PROFILE_DETAILS, profileDetails);

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(source);
        SearchHits hits = mock(SearchHits.class);
        when(hits.getHits()).thenReturn(new SearchHit[]{hit});
        when(hits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(hits);

        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        SBApiResponse response = service.getNodalOfficer("ORG1");

        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        verify(redisCacheMgr, times(1)).putCache(anyString(), any());
    }

    // ---------- getOrgDetailsFromDB(String) ----------

    @Test
    void getOrgDetailsFromDBById_returnsFirstRecord() {
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.ID, "ORG1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.singletonList(recordItem));

        Map<String, Object> result = service.getOrgDetailsFromDB("ORG1");

        assertEquals("ORG1", result.get(Constants.ID));
    }

    @Test
    void getOrgDetailsFromDBById_noRecordsReturnsNull() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null), eq(1)))
                .thenReturn(new ArrayList<>());

        Map<String, Object> result = service.getOrgDetailsFromDB("ORG1");

        assertNull(result);
    }

    // ---------- getOrgDetailsFromDB(List, Map) / getOrgDetailsFromDB(List,List) ----------

    @Test
    void getOrgDetails_populatesOrgMap() {
        Map<String, Object> content = new HashMap<>();
        content.put("name", "Org1");
        Map<String, Object> searchResponse = new HashMap<>();
        searchResponse.put("ORG1", "Org1Name");
        searchResponse.put(Constants.CONTENT, content);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, searchResponse);
        Map<String, Object> api = new HashMap<>();
        api.put(Constants.RESPONSE_CODE, Constants.OK);
        api.put(Constants.RESULT, result);
        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap())).thenReturn(api);

        Map<String, Object> orgMap = service.getOrgDetails(Collections.singletonList("ORG1"), Collections.singletonList("orgName"));

        assertNotNull(orgMap);
    }

    @Test
    void getOrgDetailsFromDB_listOverload_doesNothing() {
        // This is a no-op method retained for backward compatibility with report tooling.
        org.junit.jupiter.api.Assertions.assertDoesNotThrow(
                () -> service.getOrgDetailsFromDB(Collections.singletonList("ORG1"), new HashMap<>()));
    }

    // ---------- createParentOrg ----------

    @Test
    void createParentOrg_existingOrgUpdatesChannel() {
        OrgHierarchy parentOrg = new OrgHierarchy("ParentOrg", "parentchan", "S_1", Constants.SPV);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(1, "PARENT_SB_ID"));
        when(orgRepository.getSbOrgIdFromMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createParentOrg(parentOrg);

        assertEquals("PARENT_SB_ID", response.getResult().get(Constants.ORGANIZATION_ID));
        assertEquals("PARENT_SB_ID", parentOrg.getSbOrgId());
    }

    @Test
    void createParentOrg_newOrgCreationFailureReturnsInternalServerError() {
        OrgHierarchy parentOrg = new OrgHierarchy("ParentOrg2", "parentchan2", "S_2", Constants.SPV);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(failedApiResponse("creation failed"));

        SBApiResponse response = service.createParentOrg(parentOrg);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- createMapId prefix branches via createOrg ----------

    @Test
    void createOrg_mapIdPrefixBoard_newOrgSuccess() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Board Org");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "S_1");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.BOARD);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "boardchannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_BOARD"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_BOARD", response.getResult().get(Constants.ORGANIZATION_ID));
    }

    @Test
    void createOrg_mapIdPrefixOther_newOrgSuccess() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Other Org");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "S_1");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, "otherSubType");
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "otherchannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_OTHER"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_OTHER", response.getResult().get(Constants.ORGANIZATION_ID));
    }

    @Test
    void createOrg_mapIdCounterEnabled_computesNextNumber() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Counter Org");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "S_1");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "counterchannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(configProperties.getMapIdCounterEnabled()).thenReturn(Constants.ENABLED);
        OrgHierarchy existingSibling = new OrgHierarchy("Sibling", "siblingchan", "S_1_D_3", "S_1");

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_COUNTER"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(Collections.singletonList(existingSibling));
        when(orgRepository.findByMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_COUNTER", response.getResult().get(Constants.ORGANIZATION_ID));
    }

    // ---------- createOrg with MAP_ID already present ----------

    @Test
    void createOrg_mapIdAlreadyPresent_rootOrgIdEmpty_updatesOrgIdOnly() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Existing Mapped Org");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "S_1");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "mappedchannel");
        requestData.put(Constants.MAP_ID, "D_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_MAPPED"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_MAPPED", response.getResult().get(Constants.ORGANIZATION_ID));
        verify(orgRepository, times(1)).updateOrgIdForChannel(anyString(), eq("SB_ORG_MAPPED"));
        verify(orgRepository, never()).save(any(OrgHierarchy.class));
    }

    @Test
    void createOrg_mapIdAlreadyPresent_withRootOrgId_updatesBoth() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Existing Mapped Org2");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "S_1");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "mappedchannel2");
        requestData.put(Constants.MAP_ID, "D_2");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_X");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_MAPPED2"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_MAPPED2", response.getResult().get(Constants.ORGANIZATION_ID));
        verify(orgRepository, times(1)).updateSbOrgIdAndSbOrgRootIdForChannel(anyString(), eq("SB_ORG_MAPPED2"), eq("ROOT_X"));
    }

    // ---------- createOrg STATE org (parentMapId defaults to SPV) ----------

    @Test
    void createOrg_newStateOrg_setsParentMapIdToSpv() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "New State");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.STATE);
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.STATE);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "statechannelnew");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_STATE_1"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllBySbOrgType(anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_STATE_1", response.getResult().get(Constants.ORGANIZATION_ID));
        verify(orgRepository, times(1)).save(argThat(org -> Constants.SPV.equals(org.getParentMapId())));
    }

    // ---------- fetchStateOrMinistryDetails via createOrg BOARD subtype ----------

    @Test
    void createOrg_boardSubType_departmentAndMinistryParent_setsHierarchyDetails() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Board Dept");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "D_1");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.BOARD);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "boarddeptchannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy deptOrgDetails = new OrgHierarchy("Dept1", "deptchan", "D_1", "M_1");
        deptOrgDetails.setSbOrgSubType(Constants.DEPARTMENT);
        OrgHierarchy ministryOrgDetails = new OrgHierarchy("Ministry1", "ministrychan", "M_1", Constants.SPV);
        ministryOrgDetails.setSbOrgType(Constants.MINISTRY);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_BOARD_DEPT"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId("D_1")).thenReturn(deptOrgDetails);
        when(orgRepository.findByMapId("M_1")).thenReturn(ministryOrgDetails);

        SBApiResponse response = service.createOrg(request, "token");

        assertNotNull(response);
    }

    @Test
    void createOrg_boardSubType_directMinistryParent_setsHierarchyDetails() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Board Direct Ministry");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "M_2");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.BOARD);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "boardministrychannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy directMinistry = new OrgHierarchy("Ministry2", "ministrychan2", "M_2", Constants.SPV);
        directMinistry.setSbOrgType(Constants.MINISTRY);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_BOARD_MIN"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId("M_2")).thenReturn(directMinistry);

        SBApiResponse response = service.createOrg(request, "token");

        assertNotNull(response);
    }

    @Test
    void createOrg_boardSubType_globalNgoParent_setsHierarchyDetails() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Board Global Ngo");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "G_1");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.BOARD);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "boardngochannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy globalNgo = new OrgHierarchy("GlobalNgo1", "ngochan", "G_1", Constants.SPV);
        globalNgo.setSbOrgType(Constants.GLOBAL_NGO);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_BOARD_NGO"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId("G_1")).thenReturn(globalNgo);

        SBApiResponse response = service.createOrg(request, "token");

        assertNotNull(response);
    }

    @Test
    void createOrg_boardSubType_departmentThenGlobalNgoParent_setsHierarchyDetails() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Board Dept GlobalNgo");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "D_2");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.BOARD);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "boarddeptngochannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy deptOrgDetails = new OrgHierarchy("Dept2", "deptchan2", "D_2", "G_2");
        deptOrgDetails.setSbOrgSubType(Constants.DEPARTMENT);
        OrgHierarchy globalNgoOrgDetails = new OrgHierarchy("GlobalNgo2", "ngochan2", "G_2", Constants.SPV);
        globalNgoOrgDetails.setSbOrgType(Constants.GLOBAL_NGO);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_BOARD_DEPT_NGO"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId("D_2")).thenReturn(deptOrgDetails);
        when(orgRepository.findByMapId("G_2")).thenReturn(globalNgoOrgDetails);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_BOARD_DEPT_NGO", response.getResult().get(Constants.ORGANIZATION_ID));
    }

    @Test
    void createOrg_boardSubType_departmentThenStateParent_setsHierarchyDetails() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Board Dept State");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "D_3");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.BOARD);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "boarddeptstatechannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy deptOrgDetails = new OrgHierarchy("Dept3", "deptchan3", "D_3", "S_3");
        deptOrgDetails.setSbOrgSubType(Constants.DEPARTMENT);
        OrgHierarchy stateOrgDetails = new OrgHierarchy("State3", "statechan3", "S_3", Constants.SPV);
        stateOrgDetails.setSbOrgType(Constants.STATE);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_BOARD_DEPT_STATE"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId("D_3")).thenReturn(deptOrgDetails);
        when(orgRepository.findByMapId("S_3")).thenReturn(stateOrgDetails);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_BOARD_DEPT_STATE", response.getResult().get(Constants.ORGANIZATION_ID));
    }

    @Test
    void createOrg_boardSubType_directStateParent_setsHierarchyDetails() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Board Direct State");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "S_4");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.BOARD);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "boarddirectstatechannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy directState = new OrgHierarchy("State4", "statechan4", "S_4", Constants.SPV);
        directState.setSbOrgType(Constants.STATE);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_BOARD_DIRECT_STATE"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId("S_4")).thenReturn(directState);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_BOARD_DIRECT_STATE", response.getResult().get(Constants.ORGANIZATION_ID));
    }

    // ---------- prepareChannelName via existing channel with no DB record ----------

    @Test
    void createOrg_existingChannelNoDbRecord_preparesChannelNameFromParent() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "New Dept Via Channel");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "S_1");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "deptchannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy parent = new OrgHierarchy("State1", "statechan", "S_1", Constants.SPV);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(1, "EXISTING_ORG_ID"));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_NEW_CHANNEL"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId("S_1")).thenReturn(Collections.singletonList(parent));
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_NEW_CHANNEL", response.getResult().get(Constants.ORGANIZATION_ID));
        verify(orgRepository, times(1)).save(any(OrgHierarchy.class));
    }

    // ---------- createOrgForUserRegistration validation branch ----------

    @Test
    void createOrgForUserRegistration_missingIndividualFieldReturnsBadRequest() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.CHANNEL, "regchannel3");
        requestData.put(Constants.ORG_NAME, "Reg Org3");
        // MAP_ID intentionally missing
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.DEPARTMENT);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        SBApiResponse response = service.createOrgForUserRegistration(request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------- orgExtSearchV2 validateSearchRequest / checkParentType branches ----------

    @Test
    void orgExtSearchV2_identifierEmptyListReturnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.IDENTIFIER, new ArrayList<String>());
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        SBApiResponse response = service.orgExtSearchV2(request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void orgExtSearchV2_orgNameBlankReturnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "  ");
        filters.put(Constants.PARENT_TYPE, Constants.STATE);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        SBApiResponse response = service.orgExtSearchV2(request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void orgExtSearchV2_parentTypeEmptyListReturnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "Org");
        filters.put(Constants.PARENT_TYPE, new ArrayList<String>());
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        SBApiResponse response = service.orgExtSearchV2(request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void orgExtSearchV2_parentTypeInvalidTypeReturnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "Org");
        filters.put(Constants.PARENT_TYPE, 123);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        SBApiResponse response = service.orgExtSearchV2(request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void orgExtSearchV2_noFilterExistReturnsBadRequest() {
        Map<String, Object> filters = new HashMap<>();
        filters.put("someOtherKey", "value");
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        SBApiResponse response = service.orgExtSearchV2(request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void orgExtSearchV2_parentTypeAsListMatchesParent() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "Org");
        filters.put(Constants.PARENT_TYPE, Collections.singletonList(Constants.STATE));
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        requestData.put(Constants.LIMIT, 5);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy org1 = new OrgHierarchy("Org1", "chan1", "M_1", "S_1");
        org1.setL1MapId("S_1");
        OrgHierarchy parentState = new OrgHierarchy("StateOrg", "chan3", "S_1", Constants.SPV);
        parentState.setSbOrgType(Constants.STATE);

        when(orgRepository.searchOrgWithHierarchy("Org")).thenReturn(Collections.singletonList(org1));
        when(orgRepository.searchOrgForL1MapId(any())).thenReturn(Collections.singletonList(parentState));

        SBApiResponse response = service.orgExtSearchV2(request);

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    // ---------- update: ORG_NAME missing branch ----------

    @Test
    void update_orgNameMissingReturnsBadRequest() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.ORG_ID, "ORG1");

        SBApiResponse response = service.update(request, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------- orgExtSearch: query branch and non-OK api response branch ----------

    @Test
    void orgExtSearch_withQueryUsesQuerySearch() throws Exception {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.SB_ROOT_ORG_ID, "rootOrg1");
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        requestData.put(Constants.QUERY, "abc");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        Page<String> page = new PageImpl<>(Collections.singletonList("org1"));
        when(orgRepository.findAllBySbRootOrgIdAndQuery(eq("rootOrg1"), eq("abc"), any())).thenReturn(page);

        Map<String, Object> innerResponse = new HashMap<>();
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, innerResponse);
        Map<String, Object> api = new HashMap<>();
        api.put(Constants.RESPONSE_CODE, Constants.OK);
        api.put(Constants.RESULT, result);
        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap())).thenReturn(api);

        SBApiResponse response = service.orgExtSearch(request);

        verify(orgRepository, times(1)).findAllBySbRootOrgIdAndQuery(eq("rootOrg1"), eq("abc"), any());
        Map<String, Object> responseResult = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(1L, responseResult.get(Constants.COUNT));
    }

    @Test
    void orgExtSearch_nonOkApiResponseReturnsInternalServerError() throws Exception {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.SB_ROOT_ORG_ID, "rootOrg1");
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        Page<String> page = new PageImpl<>(Collections.singletonList("org1"));
        when(orgRepository.findAllBySbRootOrgId(eq("rootOrg1"), any())).thenReturn(page);

        Map<String, Object> api = new HashMap<>();
        api.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap())).thenReturn(api);

        SBApiResponse response = service.orgExtSearch(request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- createMapId TRAINING_INSTITUTE prefix branch ----------

    @Test
    void createOrg_mapIdPrefixTrainingInstitute_newOrgSuccess() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Training Org");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "S_1");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.TRAINING_INSTITUTE);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "trainingchannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_TRAINING"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_TRAINING", response.getResult().get(Constants.ORGANIZATION_ID));
    }

    // ---------- validateRequestFieldsOrganisationCreate: BOARD subtype missing parentMapId ----------

    @Test
    void createOrg_boardSubTypeMissingParentMapId_returnsBadRequest() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "State Board Org");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.STATE);
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.BOARD);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "stateboardchannel");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------- fetchMapIdFromDB: single matching org sets MAP_ID ----------

    @Test
    void createOrg_fetchMapIdFromDB_matchingParentSetsMapId() {
        Map<String, Object> request = validCreateOrgRequest();

        OrgHierarchy sameNameOrg = new OrgHierarchy("Test Dept", "otherchan", "D_5", "S_1");

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_FETCHMAPID"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(Collections.singletonList(sameNameOrg));
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_FETCHMAPID", response.getResult().get(Constants.ORGANIZATION_ID));
        verify(orgRepository, times(1)).updateOrgIdForChannel(anyString(), eq("SB_ORG_FETCHMAPID"));
    }

    // ---------- prepareChannelName: recursion through two hierarchy levels ----------

    @Test
    void createOrg_prepareChannelName_recursesThroughTwoLevels() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Deep Dept");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "D_1");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "deepchannel");
        requestData.put(Constants.MAP_ID, "D_1_D_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy deptParent = new OrgHierarchy("Dept1", "deptchan", "D_1", "M_1");
        OrgHierarchy ministryGrandparent = new OrgHierarchy("Ministry1", "ministrychan", "M_1", Constants.SPV);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_DEEP"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId("D_1")).thenReturn(Collections.singletonList(deptParent));
        when(orgRepository.findAllByMapId("M_1")).thenReturn(Collections.singletonList(ministryGrandparent));
        when(orgRepository.findByMapId(anyString())).thenReturn(null);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_DEEP", response.getResult().get(Constants.ORGANIZATION_ID));
        verify(orgRepository, times(1)).updateOrgIdForChannel(anyString(), eq("SB_ORG_DEEP"));
    }

    // ---------- getOrgDetails: non-OK api response branch ----------

    @Test
    void getOrgDetails_nonOkResponseReturnsEmptyMap() {
        Map<String, Object> api = new HashMap<>();
        api.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap())).thenReturn(api);

        Map<String, Object> orgMap = service.getOrgDetails(Collections.singletonList("ORG1"), Collections.singletonList("orgName"));

        assertEquals(0, orgMap.size());
    }

    // ---------- createOrgInSunbird: PARAMS key missing branch ----------

    @Test
    void createOrg_sunbirdCreationFailure_noParamsKeyReturnsInternalServerError() {
        Map<String, Object> request = validCreateOrgRequest();

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        Map<String, Object> apiWithoutParams = new HashMap<>();
        apiWithoutParams.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(apiWithoutParams);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- listOrg: GLOBAL_NGO branch ----------

    @Test
    void listOrg_globalNgoTypeUsesFindAllBySbOrgType() {
        List<OrgHierarchy> list = Collections.singletonList(new OrgHierarchy());
        when(orgRepository.findAllBySbOrgType(Constants.GLOBAL_NGO)).thenReturn(list);

        SBApiResponse response = service.listOrg(Constants.GLOBAL_NGO);

        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(1, result.get(Constants.COUNT));
    }

    // ---------- listAllOrg: ministry/state branch ----------

    @Test
    void listAllOrg_ministryTypeUsesFindAllBySbOrgType() {
        List<OrgHierarchy> list = Arrays.asList(new OrgHierarchy(), new OrgHierarchy());
        when(orgRepository.findAllBySbOrgType(Constants.MINISTRY)).thenReturn(list);

        SBApiResponse response = service.listAllOrg(Constants.MINISTRY);

        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(2, result.get(Constants.COUNT));
    }

    // ---------- createParentOrg: additional branches ----------

    @Test
    void createParentOrg_newOrgSuccess_withRootOrgId_updatesSbOrgIdAndRootId() {
        OrgHierarchy parentOrg = new OrgHierarchy("ParentOrg3", "parentchan3", "S_3", Constants.SPV);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("NEW_PARENT_ID"));
        when(orgRepository.getSbOrgIdFromMapId(anyString())).thenReturn("ROOT_SB_X");

        SBApiResponse response = service.createParentOrg(parentOrg);

        assertEquals("NEW_PARENT_ID", response.getResult().get(Constants.ORGANIZATION_ID));
        assertEquals("NEW_PARENT_ID", parentOrg.getSbOrgId());
        verify(orgRepository, times(1)).updateSbOrgIdAndSbOrgRootIdForChannel("parentchan3", "NEW_PARENT_ID", "ROOT_SB_X");
    }

    @Test
    void createParentOrg_exceptionReturnsInternalServerError() {
        OrgHierarchy parentOrg = new OrgHierarchy("ParentOrg4", "parentchan4", "S_4", Constants.SPV);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenThrow(new RuntimeException("search failed"));

        SBApiResponse response = service.createParentOrg(parentOrg);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- orgExtSearchV2: parent not found falls back to org's own sbOrgType ----------

    @Test
    void orgExtSearchV2_parentObjNotFoundUsesOrgSbOrgTypeFallback() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ORG_NAME, "Org");
        filters.put(Constants.PARENT_TYPE, Constants.MINISTRY);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.FILTERS, filters);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy org1 = new OrgHierarchy("Org1", "chan1", "M_1", Constants.SPV);
        org1.setSbOrgType(Constants.MINISTRY);

        when(orgRepository.searchOrgWithHierarchy("Org")).thenReturn(Collections.singletonList(org1));
        when(orgRepository.searchOrgForL1MapId(any())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.orgExtSearchV2(request);

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    // ---------- getOrgDetails: empty result map branch ----------

    @Test
    void getOrgDetails_emptyResultMapReturnsEmptyOrgMap() {
        Map<String, Object> api = new HashMap<>();
        api.put(Constants.RESPONSE_CODE, Constants.OK);
        api.put(Constants.RESULT, new HashMap<>());
        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap())).thenReturn(api);

        Map<String, Object> orgMap = service.getOrgDetails(Collections.singletonList("ORG1"), Collections.singletonList("orgName"));

        assertNotNull(orgMap);
        assertEquals(0, orgMap.size());
    }

    // ---------- update: updateOrgDetailsToDB optional fields (description/logo/parentPathId) ----------

    @Test
    void update_boardSubType_withDescriptionLogoAndParentPathId_includesAllFields() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.ORG_ID, "ORG1");
        request.put(Constants.ORG_NAME, "New Name");
        request.put(Constants.DESCRIPTION, "A description");
        request.put(Constants.LOGO, "logo.png");
        request.put(Constants.PARENT_PATH_ID, "path-1");

        OrgHierarchy boardOrg = new OrgHierarchy();
        boardOrg.setSbOrgSubType(Constants.BOARD);
        when(orgRepository.findAllBySbOrgId(Collections.singletonList("ORG1"))).thenReturn(Collections.singletonList(boardOrg));

        Map<String, Object> updateApiResponse = new HashMap<>();
        updateApiResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(updateApiResponse);

        SBApiResponse response = service.update(request, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(outboundService, times(1)).fetchResultUsingPatch(anyString(), any(), anyMap());
    }

    // ---------- updateV2: description-only field update (no orgName) ----------

    @Test
    void updateV2_descriptionFieldAllowed_updatesWithoutOrgName() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.ORG_ID, "ORG5");
        request.put(Constants.DESCRIPTION, "New description");

        Map<String, Object> updateApiResponse = new HashMap<>();
        updateApiResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(updateApiResponse);

        SBApiResponse response = service.updateV2(request, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(orgRepository, never()).updateOrgNameBySbOrgId(anyString(), anyString());
    }

    // ---------- createOrgForUserRegistration: existing DB record already has sbOrgId ----------

    @Test
    void createOrgForUserRegistration_existingDbRecordAlreadyHasSbOrgId_logsAndSkipsUpdate() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.CHANNEL, "regchannel4");
        requestData.put(Constants.ORG_NAME, "Reg Org4");
        requestData.put(Constants.MAP_ID, "M_4");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.DEPARTMENT);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_4"));
        OrgHierarchy existing = new OrgHierarchy();
        existing.setSbOrgId("ALREADY_SET");
        existing.setParentMapId("S_1");
        when(orgRepository.findByChannel(anyString())).thenReturn(existing);

        SBApiResponse response = service.createOrgForUserRegistration(request);

        assertEquals("SB_ORG_4", response.getResult().get(Constants.ORGANIZATION_ID));
        verify(orgRepository, never()).save(any(OrgHierarchy.class));
    }

    // ---------- createOrgForUserRegistration: org already exists, skip DB update entirely ----------

    @Test
    void createOrgForUserRegistration_orgAlreadyExists_skipsDbUpdate() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.CHANNEL, "regchannel5");
        requestData.put(Constants.ORG_NAME, "Reg Org5");
        requestData.put(Constants.MAP_ID, "M_5");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.DEPARTMENT);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(1, "EXISTING_REG_ORG_ID"));

        SBApiResponse response = service.createOrgForUserRegistration(request);

        assertEquals("EXISTING_REG_ORG_ID", response.getResult().get(Constants.ORGANIZATION_ID));
        verify(orgRepository, never()).findByChannel(anyString());
        verify(orgRepository, never()).save(any(OrgHierarchy.class));
    }

    // ---------- fetchStateOrMinistryDetails: department parent found but ministry parent missing ----------

    @Test
    void createOrg_boardSubType_departmentParentWithNullMinistry_doesNotThrow() {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.ORG_NAME, "Board Dept Orphan");
        requestData.put(Constants.ORGANIZATION_TYPE, Constants.DEPARTMENT);
        requestData.put(Constants.PARENT_MAP_ID, "D_9");
        requestData.put(Constants.ORGANIZATION_SUB_TYPE, Constants.BOARD);
        requestData.put(Constants.IS_TENANT, true);
        requestData.put(Constants.CHANNEL, "boardorphanchannel");
        requestData.put(Constants.SB_ROOT_ORG_ID, "ROOT_1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        OrgHierarchy deptOrgDetails = new OrgHierarchy("Dept9", "deptchan9", "D_9", "M_9");
        deptOrgDetails.setSbOrgSubType(Constants.DEPARTMENT);

        when(outboundService.fetchResultUsingPost(eq(SEARCH_URL), any(), anyMap()))
                .thenReturn(checkOrgExistResponse(0, null));
        when(outboundService.fetchResultUsingPost(eq(CREATE_URL), any(), anyMap()))
                .thenReturn(createOrgSunbirdResponse("SB_ORG_ORPHAN"));
        when(orgRepository.findByOrgNameAndParentMapId(anyString(), anyString())).thenReturn(null);
        when(orgRepository.findAllByMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByOrgName(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findAllByParentMapId(anyString())).thenReturn(new ArrayList<>());
        when(orgRepository.findByMapId("D_9")).thenReturn(deptOrgDetails);
        when(orgRepository.findByMapId("M_9")).thenReturn(null);

        SBApiResponse response = service.createOrg(request, "token");

        assertEquals("SB_ORG_ORPHAN", response.getResult().get(Constants.ORGANIZATION_ID));
    }

    // ---------- update: empty orgHierarchyList falls into non-board branch ----------

    @Test
    void update_emptyOrgHierarchyList_returnsInformationalOk() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.ORG_ID, "ORG3");
        request.put(Constants.ORG_NAME, "Some Name");

        when(orgRepository.findAllBySbOrgId(Collections.singletonList("ORG3"))).thenReturn(new ArrayList<>());

        SBApiResponse response = service.update(request, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.OK, response.getParams().getStatus());
        verify(orgRepository, never()).updateOrgNameBySbOrgId(anyString(), anyString());
    }
}
