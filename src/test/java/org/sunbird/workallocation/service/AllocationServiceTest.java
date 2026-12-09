package org.sunbird.workallocation.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.web.client.RestTemplate;
import org.sunbird.common.model.Response;
import org.sunbird.common.service.PdfGenerationService;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.core.exception.BadRequestException;
import org.sunbird.workallocation.model.ChildNode;
import org.sunbird.workallocation.model.CompetencyDetails;
import org.sunbird.workallocation.model.FracResponse;
import org.sunbird.workallocation.model.FracStatusInfo;
import org.sunbird.workallocation.model.ResponseData;
import org.sunbird.workallocation.model.Role;
import org.sunbird.workallocation.model.RoleCompetency;
import org.sunbird.workallocation.model.SearchCriteria;
import org.sunbird.workallocation.model.WorkAllocationDTO;
import org.sunbird.workallocation.util.FRACReqBuilder;
import org.sunbird.workallocation.util.Validator;
import org.sunbird.workallocation.util.WorkAllocationConstants;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

class AllocationServiceTest {

    @Mock private CbExtServerProperties extServerProperties;
    @Mock private RestTemplate restTemplate;
    @Mock private Validator validator;
    @Mock private IndexerService indexerService;
    @Mock private FRACReqBuilder fracReqBuilder;
    @Mock private PdfGenerationService pdfService;

    private AllocationService service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new AllocationService(extServerProperties, restTemplate, validator, extServerProperties,
                indexerService, fracReqBuilder, pdfService);
        setField("index", "workallocation");
        setField("indexType", "_doc");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = AllocationService.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private WorkAllocationDTO draftDto() {
        WorkAllocationDTO dto = new WorkAllocationDTO();
        dto.setStatus(WorkAllocationConstants.DRAFT_STATUS);
        dto.setDeptId("dept1");
        dto.setDeptName("Dept 1");
        dto.setUserId("user1");
        dto.setWaId("wa1");
        dto.setUserName("User One");
        dto.setUserEmail("user1@test.com");
        return dto;
    }

    // ---------- addWorkAllocation ----------

    @Test
    void addWorkAllocation_newDraft_success() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("token", "user1", draftDto());

        assertNotNull(response);
        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
    }

    @Test
    void addWorkAllocation_addFails_returnsFailedMessage() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(null);

        Response response = service.addWorkAllocation("token", "user1", draftDto());

        assertEquals(Constants.FAILED, response.get(Constants.MESSAGE));
    }

    @Test
    void addWorkAllocation_existingRecord_updatesViaTransition() {
        WorkAllocationDTO dto = draftDto();
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("userId", "user1");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("token", "user1", dto);

        assertNotNull(response);
    }

    @Test
    void addWorkAllocation_withUserPositionAndNoPositionId_createsPosition() throws Exception {
        WorkAllocationDTO dto = draftDto();
        dto.setUserPosition("Manager");

        when(fracReqBuilder.getPositionRequest(anyString(), anyString()))
                .thenReturn(new org.sunbird.workallocation.model.FracRequest());
        FracResponse fracResponse = new FracResponse();
        ResponseData responseData = new ResponseData();
        responseData.setId("pos1");
        fracResponse.setResponseData(responseData);
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("token", "user1", dto);

        assertNotNull(response);
        assertEquals("pos1", dto.getPositionId());
    }

    @Test
    void addWorkAllocation_withRoleCompetencyList_processesRoleAndCompetency() {
        WorkAllocationDTO dto = draftDto();
        RoleCompetency rc = new RoleCompetency();
        Role role = new Role();
        role.setId("");
        role.setName("Role1");
        rc.setRoleDetails(role);
        CompetencyDetails competency = new CompetencyDetails();
        competency.setId("comp1");
        competency.setName("Competency1");
        competency.setChildren(new ArrayList<>());
        List<CompetencyDetails> competencyDetailsList = new ArrayList<>();
        competencyDetailsList.add(competency);
        rc.setCompetencyDetails(competencyDetailsList);
        List<RoleCompetency> rcList = new ArrayList<>();
        rcList.add(rc);
        dto.setRoleCompetencyList(rcList);

        FracResponse fracResponse = new FracResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(200);
        fracResponse.setStatusInfo(statusInfo);
        ResponseData responseData = new ResponseData();
        responseData.setId("role1");
        responseData.setName("Role1");
        fracResponse.setResponseData(responseData);
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("token", "user1", dto);

        assertNotNull(response);
    }

    @Test
    void addWorkAllocation_existingRoleWithNewChildNode_fetchesUpdatedRole() {
        WorkAllocationDTO dto = draftDto();
        RoleCompetency rc = new RoleCompetency();
        Role role = new Role();
        role.setId("role1");
        role.setName("Role1");
        ChildNode newChild = new ChildNode();
        newChild.setId("");
        newChild.setName("Child1");
        role.setChildNodes(Collections.singletonList(newChild));
        rc.setRoleDetails(role);
        rc.setCompetencyDetails(new ArrayList<>());
        List<RoleCompetency> rcList = new ArrayList<>();
        rcList.add(rc);
        dto.setRoleCompetencyList(rcList);

        FracResponse fracResponse = new FracResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(200);
        fracResponse.setStatusInfo(statusInfo);
        ResponseData responseData = new ResponseData();
        responseData.setId("role1");
        responseData.setName("Role1");
        ChildNode childResponse = new ChildNode();
        childResponse.setId("newchild1");
        childResponse.setName("Child1");
        responseData.setChildren(Collections.singletonList(childResponse));
        fracResponse.setResponseData(responseData);
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("token", "user1", dto);

        assertNotNull(response);
        assertEquals(1, rc.getRoleDetails().getChildNodes().size());
        assertEquals("newchild1", rc.getRoleDetails().getChildNodes().get(0).getId());
    }

    @Test
    void addWorkAllocation_existingRoleWithExistingChildNode_keepsChildNodes() {
        WorkAllocationDTO dto = draftDto();
        RoleCompetency rc = new RoleCompetency();
        Role role = new Role();
        role.setId("role1");
        role.setName("Role1");
        ChildNode existingChild = new ChildNode();
        existingChild.setId("child1");
        existingChild.setName("Child1");
        role.setChildNodes(Collections.singletonList(existingChild));
        rc.setRoleDetails(role);
        rc.setCompetencyDetails(new ArrayList<>());
        List<RoleCompetency> rcList = new ArrayList<>();
        rcList.add(rc);
        dto.setRoleCompetencyList(rcList);

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("token", "user1", dto);

        assertNotNull(response);
        assertEquals(1, rc.getRoleDetails().getChildNodes().size());
        assertEquals("child1", rc.getRoleDetails().getChildNodes().get(0).getId());
    }

    @Test
    void addWorkAllocation_verifyRoleActivityExceptionIsCaughtAndRequestSucceeds() {
        WorkAllocationDTO dto = draftDto();
        RoleCompetency rc = new RoleCompetency();
        Role role = new Role();
        role.setId("role1");
        role.setName("Role1");
        ChildNode newChild = new ChildNode();
        newChild.setId("");
        newChild.setName("Child1");
        role.setChildNodes(Collections.singletonList(newChild));
        rc.setRoleDetails(role);
        rc.setCompetencyDetails(new ArrayList<>());
        List<RoleCompetency> rcList = new ArrayList<>();
        rcList.add(rc);
        dto.setRoleCompetencyList(rcList);

        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class)))
                .thenThrow(new RuntimeException("frac down"));

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("token", "user1", dto);

        assertNotNull(response);
        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
    }

    // ---------- updateWorkAllocation ----------

    @Test
    void updateWorkAllocation_noExistingRecord_throwsBadRequest() {
        WorkAllocationDTO dto = draftDto();
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());

        assertThrows(BadRequestException.class, () -> service.updateWorkAllocation("token", "user1", dto));
    }

    @Test
    void updateWorkAllocation_success() {
        WorkAllocationDTO dto = draftDto();
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("userId", "user1");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.updateWorkAllocation("token", "user1", dto);

        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
    }

    @Test
    void updateWorkAllocation_publishedStatus_archivesOldActive() {
        WorkAllocationDTO dto = draftDto();
        dto.setStatus(WorkAllocationConstants.PUBLISHED_STATUS);

        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("userId", "user1");
        Map<String, Object> activeObj = new HashMap<>();
        activeObj.put("id", "oldWa");
        activeObj.put("status", WorkAllocationConstants.PUBLISHED_STATUS);
        existing.put("activeWAObject", activeObj);

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.updateWorkAllocation("token", "user1", dto);

        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
    }

    @Test
    void updateWorkAllocation_updateFails_returnsFailedMessage() {
        WorkAllocationDTO dto = draftDto();
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("userId", "user1");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(null);

        Response response = service.updateWorkAllocation("token", "user1", dto);

        assertEquals(Constants.FAILED, response.get(Constants.MESSAGE));
    }

    // ---------- getUsers ----------

    @Test
    void getUsers_draftStatus_success() throws IOException {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setStatus(WorkAllocationConstants.DRAFT_STATUS);
        criteria.setDepartmentName("Dept 1");
        criteria.setPageNo(0);
        criteria.setPageSize(10);

        SearchResponse esResponse = buildSearchResponseWithWorkAllocationHit();
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(esResponse);

        SearchResponse userEsResponse = buildEmptyUserEsResponse();
        when(indexerService.getEsResult(any(), any(), any(), any()))
                .thenReturn(esResponse)
                .thenReturn(userEsResponse);

        Response response = service.getUsers(criteria);

        assertNotNull(response);
        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
    }

    @Test
    void getUsers_publishedStatus_withUserId_success() throws IOException {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setStatus(WorkAllocationConstants.PUBLISHED_STATUS);
        criteria.setDepartmentName("Dept 1");
        criteria.setUserId("user1");
        criteria.setPageNo(0);
        criteria.setPageSize(10);

        SearchResponse esResponse = buildSearchResponseWithWorkAllocationHit();
        SearchResponse userEsResponse = buildEmptyUserEsResponse();
        when(indexerService.getEsResult(any(), any(), any(), any()))
                .thenReturn(esResponse)
                .thenReturn(userEsResponse);

        Response response = service.getUsers(criteria);

        assertNotNull(response);
    }

    @Test
    void getUsers_archivedStatus_success() throws IOException {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setStatus(WorkAllocationConstants.ARCHIVED_STATUS);
        criteria.setDepartmentName("Dept 1");
        criteria.setPageNo(0);
        criteria.setPageSize(10);

        SearchResponse esResponse = buildSearchResponseWithWorkAllocationHit();
        SearchResponse userEsResponse = buildEmptyUserEsResponse();
        when(indexerService.getEsResult(any(), any(), any(), any()))
                .thenReturn(esResponse)
                .thenReturn(userEsResponse);

        Response response = service.getUsers(criteria);

        assertNotNull(response);
    }

    @Test
    void getUsers_ioException_returnsEmptyResult() throws IOException {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setStatus(WorkAllocationConstants.DRAFT_STATUS);
        criteria.setDepartmentName("Dept 1");
        criteria.setPageNo(0);
        criteria.setPageSize(10);

        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenThrow(new IOException("es down"));

        Response response = service.getUsers(criteria);

        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
        assertEquals(0L, response.get("totalhit"));
    }

    private SearchResponse buildSearchResponseWithWorkAllocationHit() {
        Map<String, Object> sourceMap = new HashMap<>();
        sourceMap.put("id", "user1");
        sourceMap.put("userId", "user1");

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(sourceMap);

        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        when(searchHits.getTotalHits()).thenReturn(1L);

        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        return searchResponse;
    }

    private SearchResponse buildEmptyUserEsResponse() {
        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.<SearchHit>emptyList().iterator());

        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        return searchResponse;
    }

    // ---------- getUserDetails ----------

    @Test
    void getUserDetails_success() throws IOException {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put("firstname", "John");
        personalDetails.put("primaryEmail", "john@test.com");

        Map<String, Object> profDetail = new HashMap<>();
        profDetail.put("name", "Dept 1");
        profDetail.put("designation", "Engineer");
        List<Map<String, Object>> profDetails = new ArrayList<>();
        profDetails.add(profDetail);

        Map<String, Object> sourceMap = new HashMap<>();
        sourceMap.put("personalDetails", personalDetails);
        sourceMap.put("professionalDetails", profDetails);
        sourceMap.put("id", "user1");

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(sourceMap);
        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);

        when(extServerProperties.getEsProfileIndex()).thenReturn("profile");
        when(extServerProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        Set<String> userIds = new HashSet<>();
        userIds.add("user1");

        Map<String, Object> result = service.getUserDetails(userIds);

        assertNotNull(result);
        assertTrue(result.containsKey("user1"));
    }

    // ---------- extractUserDetails ----------

    @Test
    void extractUserDetails_withEmptyProfessionalDetails() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put("firstname", "Jane");
        personalDetails.put("primaryEmail", "jane@test.com");

        Map<String, Object> sourceMap = new HashMap<>();
        sourceMap.put("personalDetails", personalDetails);
        sourceMap.put("professionalDetails", new ArrayList<>());
        sourceMap.put("id", "user2");

        Map<String, Object> result = service.extractUserDetails(sourceMap);

        assertEquals("Jane", result.get("first_name"));
        assertEquals("user2", result.get("wid"));
    }

    // ---------- getUserSearchData ----------

    @Test
    void getUserSearchData_emptySearchTerm_throwsBadRequest() {
        assertThrows(BadRequestException.class, () -> service.getUserSearchData(""));
    }

    @Test
    void getUserSearchData_success() throws IOException {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put("firstname", "John");
        personalDetails.put("primaryEmail", "john@test.com");
        Map<String, Object> sourceMap = new HashMap<>();
        sourceMap.put("personalDetails", personalDetails);
        sourceMap.put("id", "user1");

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(sourceMap);
        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);

        when(indexerService.getEsResult(any(), any(), any(), any())).thenReturn(searchResponse);

        List<Map<String, Object>> result = service.getUserSearchData("john");

        assertEquals(1, result.size());
    }

    // ---------- userAutoComplete ----------

    @Test
    void userAutoComplete_success() throws IOException {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put("firstname", "John");
        personalDetails.put("primaryEmail", "john@test.com");
        Map<String, Object> sourceMap = new HashMap<>();
        sourceMap.put("personalDetails", personalDetails);
        sourceMap.put("id", "user1");

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(sourceMap);
        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);

        when(indexerService.getEsResult(any(), any(), any(), any())).thenReturn(searchResponse);

        Response response = service.userAutoComplete("john");

        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
        List<?> data = (List<?>) response.get(Constants.DATA);
        assertEquals(1, data.size());
    }

    @Test
    void userAutoComplete_ioException_returnsEmptyResult() throws IOException {
        when(indexerService.getEsResult(any(), any(), any(), any())).thenThrow(new IOException("down"));

        Response response = service.userAutoComplete("john");

        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
        List<?> data = (List<?>) response.get(Constants.DATA);
        assertTrue(data.isEmpty());
    }

    // ---------- createUserPosition ----------

    @Test
    void createUserPosition_success() {
        when(fracReqBuilder.getPositionRequest(anyString(), anyString()))
                .thenReturn(new org.sunbird.workallocation.model.FracRequest());
        FracResponse fracResponse = new FracResponse();
        ResponseData responseData = new ResponseData();
        responseData.setId("pos1");
        fracResponse.setResponseData(responseData);
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        String positionId = service.createUserPosition("token", "Manager");

        assertEquals("pos1", positionId);
    }

    @Test
    void createUserPosition_nullResponse_returnsNull() {
        when(fracReqBuilder.getPositionRequest(anyString(), anyString()))
                .thenReturn(new org.sunbird.workallocation.model.FracRequest());
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(null);

        String positionId = service.createUserPosition("token", "Manager");

        assertEquals(null, positionId);
    }

    // ---------- fetchAddedRole ----------

    @Test
    void fetchAddedRole_statusOk_returnsProcessedRole() throws JsonProcessingException {
        Role role = new Role();
        role.setId("");
        role.setName("Role1");

        FracResponse fracResponse = new FracResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(200);
        fracResponse.setStatusInfo(statusInfo);
        ResponseData responseData = new ResponseData();
        responseData.setId("role1");
        responseData.setName("Role1");
        responseData.setType("ROLE");
        responseData.setStatus("ACTIVE");
        responseData.setSource("FRAC");
        responseData.setDescription("desc");
        ChildNode childResponse = new ChildNode();
        childResponse.setId("child1");
        childResponse.setName("Child1");
        List<ChildNode> children = new ArrayList<>();
        children.add(childResponse);
        responseData.setChildren(children);
        fracResponse.setResponseData(responseData);

        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        Role result = service.fetchAddedRole("token", role, null);

        assertEquals("role1", result.getId());
        assertEquals(1, result.getChildNodes().size());
    }

    @Test
    void fetchAddedRole_statusNotOk_returnsOriginalRole() throws JsonProcessingException {
        Role role = new Role();
        role.setId("");
        role.setName("Role1");

        FracResponse fracResponse = new FracResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(500);
        fracResponse.setStatusInfo(statusInfo);
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        Role result = service.fetchAddedRole("token", role, null);

        assertEquals(role, result);
    }

    // ---------- addOrUpdateCompetencyToFrac ----------

    @Test
    void addOrUpdateCompetencyToFrac_newCompetency_success() {
        CompetencyDetails competency = new CompetencyDetails();
        competency.setId("");
        competency.setName("Comp1");
        List<CompetencyDetails> oldList = new ArrayList<>();
        oldList.add(competency);
        List<CompetencyDetails> newList = new ArrayList<>();

        FracResponse fracResponse = new FracResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(200);
        fracResponse.setStatusInfo(statusInfo);
        ResponseData responseData = new ResponseData();
        responseData.setId("comp1");
        responseData.setName("Comp1");
        fracResponse.setResponseData(responseData);
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        service.addOrUpdateCompetencyToFrac("token", oldList, newList);

        assertEquals(1, newList.size());
        assertEquals("comp1", newList.get(0).getId());
    }

    @Test
    void addOrUpdateCompetencyToFrac_existingCompetencyNoNewChild_keepsAsIs() {
        CompetencyDetails competency = new CompetencyDetails();
        competency.setId("comp1");
        competency.setName("Comp1");
        org.sunbird.workallocation.model.Child child = new org.sunbird.workallocation.model.Child();
        child.setId("child1");
        List<org.sunbird.workallocation.model.Child> children = new ArrayList<>();
        children.add(child);
        competency.setChildren(children);

        List<CompetencyDetails> oldList = new ArrayList<>();
        oldList.add(competency);
        List<CompetencyDetails> newList = new ArrayList<>();

        service.addOrUpdateCompetencyToFrac("token", oldList, newList);

        assertEquals(1, newList.size());
        assertEquals(competency, newList.get(0));
    }

    @Test
    void addOrUpdateCompetencyToFrac_exceptionDuringProcessing_logsAndContinues() {
        CompetencyDetails competency = new CompetencyDetails();
        competency.setId("");
        competency.setName("Comp1");
        List<CompetencyDetails> oldList = new ArrayList<>();
        oldList.add(competency);
        List<CompetencyDetails> newList = new ArrayList<>();

        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class)))
                .thenThrow(new RuntimeException("frac down"));

        service.addOrUpdateCompetencyToFrac("token", oldList, newList);

        assertEquals(0, newList.size());
    }

    // ---------- getWaPdf ----------

    @Test
    void getWaPdf_noExistingRecord_returnsErrorPdf() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        byte[] errorBytes = "error".getBytes();
        when(pdfService.getWaErrorPdf(anyString())).thenReturn(errorBytes);

        byte[] result = service.getWaPdf("user1", "wa1");

        assertEquals(errorBytes, result);
    }

    @Test
    void getWaPdf_noMatchingWaId_returnsErrorPdf() {
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        byte[] errorBytes = "error".getBytes();
        when(pdfService.getWaErrorPdf(anyString())).thenReturn(errorBytes);

        byte[] result = service.getWaPdf("user1", "nonexistent-wa");

        assertEquals(errorBytes, result);
    }

    @Test
    void getWaPdf_activeMatch_returnsGeneratedPdf() {
        Map<String, Object> activeObj = new HashMap<>();
        activeObj.put("id", "wa1");
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("activeWAObject", activeObj);
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        byte[] pdfBytes = "pdf".getBytes();
        when(pdfService.getWAPdf(any(), anyString())).thenReturn(pdfBytes);

        byte[] result = service.getWaPdf("user1", "wa1");

        assertEquals(pdfBytes, result);
    }

    @Test
    void getWaPdf_draftMatch_returnsGeneratedPdf() {
        Map<String, Object> draftObj = new HashMap<>();
        draftObj.put("id", "wa1");
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("draftWAObject", draftObj);
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        byte[] pdfBytes = "pdf".getBytes();
        when(pdfService.getWAPdf(any(), anyString())).thenReturn(pdfBytes);

        byte[] result = service.getWaPdf("user1", "wa1");

        assertEquals(pdfBytes, result);
    }

    // ---------- createUserPosition exception branch ----------

    @Test
    void createUserPosition_jsonProcessingException_returnsNull() throws Exception {
        when(fracReqBuilder.getPositionRequest(anyString(), anyString()))
                .thenReturn(new org.sunbird.workallocation.model.FracRequest());

        ObjectMapper spyMapper = spy(new ObjectMapper());
        doThrow(new JsonProcessingException("fail") {
        }).when(spyMapper).writeValueAsString(any());
        setField("mapper", spyMapper);

        String positionId = service.createUserPosition("token", "Manager");

        assertEquals(null, positionId);
    }

    // ---------- verifyCompetencyDetails mismatch branch (via addWorkAllocation) ----------

    @Test
    void addWorkAllocation_competencyMismatch_logsErrorAndSkipsUpdate() {
        WorkAllocationDTO dto = draftDto();
        RoleCompetency rc = new RoleCompetency();
        CompetencyDetails competency = new CompetencyDetails();
        competency.setId("");
        competency.setName("Comp1");
        List<CompetencyDetails> competencyDetailsList = new ArrayList<>();
        competencyDetailsList.add(competency);
        rc.setCompetencyDetails(competencyDetailsList);
        List<RoleCompetency> rcList = new ArrayList<>();
        rcList.add(rc);
        dto.setRoleCompetencyList(rcList);

        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class)))
                .thenThrow(new RuntimeException("frac down"));

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("token", "user1", dto);

        assertNotNull(response);
    }

    // ---------- extractUserDetails empty map branch ----------

    @Test
    void extractUserDetails_withEmptyProfessionalDetailsMap_returnsEmptyStrings() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put("firstname", "Jane");
        personalDetails.put("primaryEmail", "jane@test.com");

        List<Map<String, Object>> profDetails = new ArrayList<>();
        profDetails.add(new HashMap<>());

        Map<String, Object> sourceMap = new HashMap<>();
        sourceMap.put("personalDetails", personalDetails);
        sourceMap.put("professionalDetails", profDetails);
        sourceMap.put("id", "user3");

        Map<String, Object> result = service.extractUserDetails(sourceMap);

        assertEquals("", result.get("department_name"));
        assertEquals("", result.get("designation"));
    }

    // ---------- getUserDetails wid empty branch ----------

    @Test
    void getUserDetails_widEmpty_skipsResult() throws IOException {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put("firstname", "John");
        personalDetails.put("primaryEmail", "john@test.com");

        Map<String, Object> sourceMap = new HashMap<>();
        sourceMap.put("personalDetails", personalDetails);
        sourceMap.put("professionalDetails", new ArrayList<>());

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(sourceMap);
        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);

        when(extServerProperties.getEsProfileIndex()).thenReturn("profile");
        when(extServerProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        Set<String> userIds = new HashSet<>();
        userIds.add("user1");

        Map<String, Object> result = service.getUserDetails(userIds);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    // ---------- waObjectTransition branches ----------

    @Test
    void addWorkAllocation_existingDraftAlreadyPresent_skipsCreatedAtAssignment() {
        WorkAllocationDTO dto = draftDto();
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("userId", "user1");
        Map<String, Object> draftObj = new HashMap<>();
        draftObj.put("id", "wa1");
        draftObj.put("status", WorkAllocationConstants.DRAFT_STATUS);
        existing.put("draftWAObject", draftObj);

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("token", "user1", dto);

        assertNotNull(response);
    }

    @Test
    void updateWorkAllocation_publishedStatus_noExistingActive_setsCreatedAt() {
        WorkAllocationDTO dto = draftDto();
        dto.setStatus(WorkAllocationConstants.PUBLISHED_STATUS);

        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("userId", "user1");

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.updateWorkAllocation("token", "user1", dto);

        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
    }

    // ---------- addWorkAllocation draft with empty userId/waId ----------

    @Test
    void addWorkAllocation_draftWithEmptyUserIdAndWaId_generatesIds() {
        WorkAllocationDTO dto = draftDto();
        dto.setUserId(null);
        dto.setWaId(null);

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("token", "user1", dto);

        assertNotNull(dto.getUserId());
        assertNotNull(dto.getWaId());
        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
    }

    // ---------- updateWorkAllocation with role competency and user position ----------

    @Test
    void updateWorkAllocation_withRoleCompetencyAndUserPosition_processesRoleAndCreatesPosition() {
        WorkAllocationDTO dto = draftDto();
        dto.setUserPosition("Manager");
        RoleCompetency rc = new RoleCompetency();
        Role role = new Role();
        role.setId("");
        role.setName("Role1");
        rc.setRoleDetails(role);
        List<RoleCompetency> rcList = new ArrayList<>();
        rcList.add(rc);
        dto.setRoleCompetencyList(rcList);

        FracResponse fracResponse = new FracResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(200);
        fracResponse.setStatusInfo(statusInfo);
        ResponseData responseData = new ResponseData();
        responseData.setId("role1");
        responseData.setName("Role1");
        fracResponse.setResponseData(responseData);
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        when(fracReqBuilder.getPositionRequest(anyString(), anyString()))
                .thenReturn(new org.sunbird.workallocation.model.FracRequest());

        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("userId", "user1");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.updateWorkAllocation("token", "user1", dto);

        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
        assertEquals("role1", dto.getPositionId());
    }

    // ---------- verifyRoleActivity: existing role with no child nodes ----------

    @Test
    void addWorkAllocation_existingRoleWithNoChildNodes_doesNothing() {
        WorkAllocationDTO dto = draftDto();
        RoleCompetency rc = new RoleCompetency();
        Role role = new Role();
        role.setId("role1");
        role.setName("Role1");
        role.setChildNodes(new ArrayList<>());
        rc.setRoleDetails(role);
        rc.setCompetencyDetails(new ArrayList<>());
        List<RoleCompetency> rcList = new ArrayList<>();
        rcList.add(rc);
        dto.setRoleCompetencyList(rcList);

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("token", "user1", dto);

        assertNotNull(response);
        assertEquals(0, rc.getRoleDetails().getChildNodes().size());
    }

    // ---------- createUserPosition: response present but responseData empty ----------

    @Test
    void createUserPosition_responseDataEmpty_returnsNull() {
        when(fracReqBuilder.getPositionRequest(anyString(), anyString()))
                .thenReturn(new org.sunbird.workallocation.model.FracRequest());
        FracResponse fracResponse = new FracResponse();
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        String positionId = service.createUserPosition("token", "Manager");

        assertNull(positionId);
    }

    // ---------- fetchAddedRole: null response and no children ----------

    @Test
    void fetchAddedRole_nullResponse_returnsOriginalRole() throws JsonProcessingException {
        Role role = new Role();
        role.setId("");
        role.setName("Role1");
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(null);

        Role result = service.fetchAddedRole("token", role, null);

        assertEquals(role, result);
    }

    @Test
    void fetchAddedRole_statusOk_noChildren_returnsRoleWithoutChildNodes() throws JsonProcessingException {
        Role role = new Role();
        role.setId("");
        role.setName("Role1");

        FracResponse fracResponse = new FracResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(200);
        fracResponse.setStatusInfo(statusInfo);
        ResponseData responseData = new ResponseData();
        responseData.setId("role1");
        responseData.setName("Role1");
        fracResponse.setResponseData(responseData);
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        Role result = service.fetchAddedRole("token", role, null);

        assertEquals("role1", result.getId());
        assertNull(result.getChildNodes());
    }

    // ---------- addOrUpdateCompetencyToFrac: status not ok / null response / children present ----------

    @Test
    void addOrUpdateCompetencyToFrac_statusNotOk_returnsOriginalCompetency() {
        CompetencyDetails competency = new CompetencyDetails();
        competency.setId("");
        competency.setName("Comp1");
        List<CompetencyDetails> oldList = new ArrayList<>();
        oldList.add(competency);
        List<CompetencyDetails> newList = new ArrayList<>();

        FracResponse fracResponse = new FracResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(500);
        fracResponse.setStatusInfo(statusInfo);
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        service.addOrUpdateCompetencyToFrac("token", oldList, newList);

        assertEquals(1, newList.size());
        assertEquals(competency, newList.get(0));
    }

    @Test
    void addOrUpdateCompetencyToFrac_nullResponse_returnsOriginalCompetency() {
        CompetencyDetails competency = new CompetencyDetails();
        competency.setId("");
        competency.setName("Comp1");
        List<CompetencyDetails> oldList = new ArrayList<>();
        oldList.add(competency);
        List<CompetencyDetails> newList = new ArrayList<>();

        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(null);

        service.addOrUpdateCompetencyToFrac("token", oldList, newList);

        assertEquals(1, newList.size());
        assertEquals(competency, newList.get(0));
    }

    @Test
    void addOrUpdateCompetencyToFrac_statusOkWithChildren_processesChildCompetencyLevels() {
        CompetencyDetails competency = new CompetencyDetails();
        competency.setId("");
        competency.setName("Comp1");
        List<CompetencyDetails> oldList = new ArrayList<>();
        oldList.add(competency);
        List<CompetencyDetails> newList = new ArrayList<>();

        FracResponse fracResponse = new FracResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(200);
        fracResponse.setStatusInfo(statusInfo);
        ResponseData responseData = new ResponseData();
        responseData.setId("comp1");
        responseData.setName("Comp1");
        responseData.setType("COMPETENCY");
        responseData.setStatus("ACTIVE");
        responseData.setSource("FRAC");
        responseData.setDescription("desc");
        ChildNode childNode = new ChildNode();
        childNode.setId("child1");
        childNode.setType("LEVEL");
        childNode.setName("Level1");
        childNode.setStatus("ACTIVE");
        childNode.setSource("FRAC");
        childNode.setLevel("1");
        childNode.setDescription("level desc");
        responseData.setChildren(Collections.singletonList(childNode));
        fracResponse.setResponseData(responseData);
        when(restTemplate.postForObject(anyString(), any(), eq(FracResponse.class))).thenReturn(fracResponse);

        service.addOrUpdateCompetencyToFrac("token", oldList, newList);

        assertEquals(1, newList.size());
        assertEquals("comp1", newList.get(0).getId());
        assertEquals(1, newList.get(0).getChildren().size());
        assertEquals("child1", newList.get(0).getChildren().get(0).getId());
    }

    // ---------- getWaPdf: active/draft present but waId mismatch ----------

    @Test
    void getWaPdf_activePresentButWaIdMismatch_returnsErrorPdf() {
        Map<String, Object> activeObj = new HashMap<>();
        activeObj.put("id", "otherWaId");
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("activeWAObject", activeObj);
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        byte[] errorBytes = "error".getBytes();
        when(pdfService.getWaErrorPdf(anyString())).thenReturn(errorBytes);

        byte[] result = service.getWaPdf("user1", "wa1");

        assertEquals(errorBytes, result);
    }

    @Test
    void getWaPdf_draftPresentButWaIdMismatch_returnsErrorPdf() {
        Map<String, Object> draftObj = new HashMap<>();
        draftObj.put("id", "otherDraftId");
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("draftWAObject", draftObj);
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        byte[] errorBytes = "error".getBytes();
        when(pdfService.getWaErrorPdf(anyString())).thenReturn(errorBytes);

        byte[] result = service.getWaPdf("user1", "wa1");

        assertEquals(errorBytes, result);
    }

    // ---------- waObjectTransition: deep-copy deserialization failure ----------

    @Test
    void addWorkAllocation_deepCopyDeserializationFails_stillSucceeds() throws Exception {
        WorkAllocationDTO dto = draftDto();
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("userId", "user1");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        ObjectMapper spyMapper = spy(new ObjectMapper());
        doThrow(new JsonProcessingException("boom") {
        }).when(spyMapper).readValue(anyString(), eq(org.sunbird.workallocation.model.WorkAllocation.class));
        setField("mapper", spyMapper);

        Response response = service.addWorkAllocation("token", "user1", dto);

        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
    }

    @Test
    void updateWorkAllocation_deepCopyDeserializationFails_setsCreatedAt() throws Exception {
        WorkAllocationDTO dto = draftDto();
        dto.setStatus(WorkAllocationConstants.PUBLISHED_STATUS);
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "user1");
        existing.put("userId", "user1");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        ObjectMapper spyMapper = spy(new ObjectMapper());
        doThrow(new JsonProcessingException("boom") {
        }).when(spyMapper).readValue(anyString(), eq(org.sunbird.workallocation.model.WorkAllocation.class));
        setField("mapper", spyMapper);

        Response response = service.updateWorkAllocation("token", "user1", dto);

        assertEquals(Constants.SUCCESSFUL, response.get(Constants.MESSAGE));
    }
}
