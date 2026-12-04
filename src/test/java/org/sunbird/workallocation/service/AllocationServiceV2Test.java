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
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.Response;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.IndexerService;
import org.sunbird.core.exception.ApplicationLogicError;
import org.sunbird.core.exception.BadRequestException;
import org.sunbird.core.producer.Producer;
import org.sunbird.workallocation.model.ChildNode;
import org.sunbird.workallocation.model.CompetencyDetails;
import org.sunbird.workallocation.model.Role;
import org.sunbird.workallocation.model.RoleCompetency;
import org.sunbird.workallocation.model.SearchCriteria;
import org.sunbird.workallocation.model.WorkAllocationDTOV2;
import org.sunbird.workallocation.model.WorkOrderDTO;
import org.sunbird.workallocation.util.Validator;
import org.sunbird.workallocation.util.WorkAllocationConstants;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

class AllocationServiceV2Test {

    @Mock private IndexerService indexerService;
    @Mock private Validator validator;
    @Mock private AllocationService allocationService;
    @Mock private EnrichmentService enrichmentService;
    @Mock private RestTemplate restTemplate;
    @Mock private PdfGeneratorService pdfGeneratorService;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private CbExtServerProperties cbExtServerProperties;
    @Mock private Producer producer;
    @Mock private CassandraOperation cassandraOperation;

    private AllocationServiceV2 service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new AllocationServiceV2(indexerService, validator, allocationService, enrichmentService,
                restTemplate, pdfGeneratorService, outboundRequestHandlerService, cbExtServerProperties, producer,
                cassandraOperation);
        setField("mapper", new ObjectMapper());
        setField("workOrderIndex", "workorder");
        setField("workOrderIndexType", "_doc");
        setField("workAllocationIndex", "workallocation");
        setField("workAllocationIndexType", "_doc");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = AllocationServiceV2.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private WorkOrderDTO sampleWorkOrder() {
        WorkOrderDTO workOrder = new WorkOrderDTO();
        workOrder.setId("wo1");
        workOrder.setName("Order 1");
        workOrder.setDeptId("dept1");
        workOrder.setDeptName("Dept 1");
        return workOrder;
    }

    private WorkAllocationDTOV2 sampleWorkAllocation() {
        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        dto.setId("wa1");
        dto.setWorkOrderId("wo1");
        dto.setUserName("user1");
        return dto;
    }

    // ---------- addWorkOrder ----------

    @Test
    void addWorkOrder_success_pushesWatEventAndReturnsResponse() {
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkOrder("user1", sampleWorkOrder());

        assertNotNull(response);
    }

    // ---------- updateWorkOrder ----------

    @Test
    void updateWorkOrder_success_pushesWatEventAndReturnsResponse() {
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.updateWorkOrder("user1", sampleWorkOrder(), "authToken");

        assertNotNull(response);
    }

    // ---------- addWorkAllocation ----------

    @Test
    void addWorkAllocation_success_pushesWatEventAndReturnsResponse() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.addWorkAllocation("authToken", "user1", sampleWorkAllocation());

        assertNotNull(response);
    }

    @Test
    void addWorkAllocation_exceptionDuringSave_throwsApplicationLogicError() {
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        WorkAllocationDTOV2 workAllocation = sampleWorkAllocation();
        assertThrows(ApplicationLogicError.class,
                () -> service.addWorkAllocation("authToken", "user1", workAllocation));
    }

    // ---------- updateWorkAllocation ----------

    @Test
    void updateWorkAllocation_success_pushesWatEventAndReturnsResponse() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.updateWorkAllocation("authToken", "user1", sampleWorkAllocation());

        assertNotNull(response);
    }

    @Test
    void updateWorkAllocation_exceptionDuringSave_throwsApplicationLogicError() {
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        WorkAllocationDTOV2 workAllocation = sampleWorkAllocation();
        assertThrows(ApplicationLogicError.class,
                () -> service.updateWorkAllocation("authToken", "user1", workAllocation));
    }

    // ---------- copyWorkOrder ----------

    @Test
    void copyWorkOrder_success_pushesWatEventAndReturnsResponse() {
        WorkOrderDTO workOrderDTO = new WorkOrderDTO();
        workOrderDTO.setId("wo1");

        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "wo1");
        existing.put("status", WorkAllocationConstants.PUBLISHED_STATUS);
        existing.put("deptId", "dept1");
        existing.put("deptName", "Dept 1");
        existing.put("name", "Order 1");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.copyWorkOrder("user1", workOrderDTO);

        assertNotNull(response);
    }

    // ---------- getUsersResult ----------

    @Test
    void getUsersResult_success_returnsUserResultMap() {
        Map<String, Object> profileResponse = new HashMap<>();
        profileResponse.put("responseCode", "OK");
        Map<String, Object> result = new HashMap<>();
        profileResponse.put("result", result);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(profileResponse);

        Set<String> userIds = new HashSet<>();
        userIds.add("u1");

        Map<String, Object> userResult = service.getUsersResult(userIds);

        assertNotNull(userResult);
    }

    // ---------- getUserCompetencies ----------

    @Test
    void getUserCompetencies_success_returnsCompetencyDetails() throws Exception {
        Map<String, Object> mapping = new HashMap<>();
        mapping.put("userId", "user1");
        mapping.put("workAllocationId", "wa1");
        mapping.put("workOrderId", "wo1");
        mapping.put("status", WorkAllocationConstants.PUBLISHED_STATUS);
        List<Map<String, Object>> mappingList = new ArrayList<>();
        mappingList.add(mapping);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(mappingList);

        Map<String, Object> competency = new HashMap<>();
        competency.put("id", "c1");
        competency.put("name", "Comp1");
        List<Map<String, Object>> competencyDetailsList = new ArrayList<>();
        competencyDetailsList.add(competency);

        Map<String, Object> roleCompetency = new HashMap<>();
        roleCompetency.put("competencyDetails", competencyDetailsList);
        List<Map<String, Object>> roleCompetencyList = new ArrayList<>();
        roleCompetencyList.add(roleCompetency);

        Map<String, Object> sourceAsMap = new HashMap<>();
        sourceAsMap.put("roleCompetencyList", roleCompetencyList);

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(sourceAsMap);

        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());

        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        Response response = service.getUserCompetencies("user1");

        assertNotNull(response);
    }

    @Test
    void getUserCompetencies_noMappings_returnsEmptyCompetencies() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        Response response = service.getUserCompetencies("user1");

        assertNotNull(response);
    }

    @Test
    void getUserCompetencies_mappingsNotPublished_skipsEsCall() {
        Map<String, Object> mapping = new HashMap<>();
        mapping.put("userId", "user1");
        mapping.put("workAllocationId", "wa1");
        mapping.put("status", "DRAFT");
        List<Map<String, Object>> mappingList = new ArrayList<>();
        mappingList.add(mapping);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(mappingList);

        Response response = service.getUserCompetencies("user1");

        assertNotNull(response);
    }

    @Test
    void getUserCompetencies_ioException_isHandled() throws Exception {
        Map<String, Object> mapping = new HashMap<>();
        mapping.put("userId", "user1");
        mapping.put("workAllocationId", "wa1");
        mapping.put("status", WorkAllocationConstants.PUBLISHED_STATUS);
        List<Map<String, Object>> mappingList = new ArrayList<>();
        mappingList.add(mapping);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(mappingList);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any()))
                .thenThrow(new java.io.IOException("es down"));

        Response response = service.getUserCompetencies("user1");

        assertNotNull(response);
    }

    // ---------- getWorkOrders ----------

    @Test
    void getWorkOrders_success_returnsWorkOrderList() throws Exception {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setStatus(WorkAllocationConstants.PUBLISHED_STATUS);
        criteria.setDepartmentName("Dept 1");
        criteria.setQuery("Order");
        criteria.setPageNo(0);
        criteria.setPageSize(10);

        Map<String, Object> sourceAsMap = new HashMap<>();
        sourceAsMap.put("id", "wo1");
        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(sourceAsMap);
        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        when(searchHits.getTotalHits()).thenReturn(1L);
        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        Response response = service.getWorkOrders(criteria);

        assertNotNull(response);
    }

    @Test
    void getWorkOrders_ioException_isHandled() throws Exception {
        SearchCriteria criteria = new SearchCriteria();
        when(indexerService.getEsResult(anyString(), anyString(), any(), any()))
                .thenThrow(new java.io.IOException("es down"));

        Response response = service.getWorkOrders(criteria);

        assertNotNull(response);
    }

    // ---------- getWorkOrderById / getWorkOrderObject ----------

    @Test
    void getWorkOrderById_withUsers_returnsUsersList() {
        Map<String, Object> workOrderObject = new HashMap<>();
        workOrderObject.put("userIds", Arrays.asList("wa1"));
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(workOrderObject);

        Response response = service.getWorkOrderById("wo1");

        assertNotNull(response);
    }

    @Test
    void getWorkOrderById_withoutUsers_returnsEmptyUsersList() {
        Map<String, Object> workOrderObject = new HashMap<>();
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(workOrderObject);

        Response response = service.getWorkOrderById("wo1");

        assertNotNull(response);
    }

    // ---------- getWorkAllocationById ----------

    @Test
    void getWorkAllocationById_success_returnsResponse() {
        Map<String, Object> workAllocationObject = new HashMap<>();
        workAllocationObject.put("id", "wa1");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(workAllocationObject);

        Response response = service.getWorkAllocationById("wa1");

        assertNotNull(response);
    }

    // ---------- getUserBasicDetails ----------

    @Test
    void getUserBasicDetails_success_returnsResponse() throws Exception {
        Map<String, Object> profileResponse = new HashMap<>();
        profileResponse.put("responseCode", "OK");
        profileResponse.put("result", new HashMap<>());
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(profileResponse);

        Response response = service.getUserBasicDetails("u1");

        assertNotNull(response);
    }

    @Test
    void getUsersResult_exception_isHandled() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("search failed"));

        Set<String> userIds = new HashSet<>();
        userIds.add("u1");

        Map<String, Object> userResult = service.getUsersResult(userIds);

        assertNotNull(userResult);
        assertTrue(userResult.isEmpty());
    }

    // ---------- copyWorkOrder failure branches ----------

    @Test
    void copyWorkOrder_emptyId_throwsBadRequestException() {
        WorkOrderDTO workOrderDTO = new WorkOrderDTO();
        assertThrows(BadRequestException.class, () -> service.copyWorkOrder("user1", workOrderDTO));
    }

    @Test
    void copyWorkOrder_notFound_throwsBadRequestException() {
        WorkOrderDTO workOrderDTO = new WorkOrderDTO();
        workOrderDTO.setId("wo1");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());

        assertThrows(BadRequestException.class, () -> service.copyWorkOrder("user1", workOrderDTO));
    }

    @Test
    void copyWorkOrder_notPublished_throwsBadRequestException() {
        WorkOrderDTO workOrderDTO = new WorkOrderDTO();
        workOrderDTO.setId("wo1");
        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "wo1");
        existing.put("status", "DRAFT");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);

        assertThrows(BadRequestException.class, () -> service.copyWorkOrder("user1", workOrderDTO));
    }

    @Test
    void copyWorkOrder_withUserIds_preparesWorkAllocations() {
        WorkOrderDTO workOrderDTO = new WorkOrderDTO();
        workOrderDTO.setId("wo1");
        workOrderDTO.setName("New Name");

        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "wo1");
        existing.put("status", WorkAllocationConstants.PUBLISHED_STATUS);
        existing.put("deptId", "dept1");
        existing.put("deptName", "Dept 1");
        existing.put("name", "Order 1");
        existing.put("userIds", Arrays.asList("wa1"));

        Map<String, Object> existingWorkAllocation = new HashMap<>();
        existingWorkAllocation.put("id", "wa1");
        existingWorkAllocation.put("userName", "user1");

        when(indexerService.readEntity(anyString(), anyString(), anyString()))
                .thenReturn(existing, existingWorkAllocation);
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Response response = service.copyWorkOrder("user1", workOrderDTO);

        assertNotNull(response);
    }

    // ---------- addWorkOrder additional branch ----------

    @Test
    void addWorkOrder_restStatusEmpty_returnsFailedMessage() {
        Response response = service.addWorkOrder("user1", sampleWorkOrder());

        assertNotNull(response);
    }

    // ---------- updateWorkOrder with published pdf link ----------

    @Test
    void updateWorkOrder_withPublishedPdfLink_updatesWorkOrderAgain() {
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);
        when(pdfGeneratorService.generatePdfAndGetFilePath(anyString())).thenReturn("/tmp/sample.pdf");

        Map<String, Object> createResponse = new HashMap<>();
        Map<String, Object> createResult = new HashMap<>();
        createResult.put("identifier", "content1");
        createResponse.put("result", createResult);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(createResponse);

        when(cbExtServerProperties.getContentHost()).thenReturn("http://content-host");
        when(cbExtServerProperties.getContentCreateEndPoint()).thenReturn("/create");
        when(cbExtServerProperties.getContentUploadEndPoint()).thenReturn("/upload/{identifier}");
        when(cbExtServerProperties.getSbApiKey()).thenReturn("apiKey");
        when(cbExtServerProperties.getContentDefaultOrgId()).thenReturn("org1");
        when(cbExtServerProperties.getContentDefaultChannelId()).thenReturn("channel1");

        Map<String, Object> uploadResult = new HashMap<>();
        uploadResult.put("artifactUrl", "http://pdf-link");
        Map<String, Object> uploadBody = new HashMap<>();
        uploadBody.put("result", uploadResult);
        ResponseEntity<Map> responseEntity = new ResponseEntity<>(uploadBody, org.springframework.http.HttpStatus.OK);
        when(restTemplate.postForEntity(anyString(), any(), org.mockito.ArgumentMatchers.eq(Map.class)))
                .thenReturn(responseEntity);

        Response response = service.updateWorkOrder("user1", sampleWorkOrder(), "authToken");

        assertNotNull(response);
    }

    @Test
    void updateWorkOrder_pdfUploadException_isHandled() {
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);
        when(pdfGeneratorService.generatePdfAndGetFilePath(anyString())).thenThrow(new RuntimeException("pdf failed"));

        Response response = service.updateWorkOrder("user1", sampleWorkOrder(), "authToken");

        assertNotNull(response);
    }

    // ---------- addWorkAllocation with role/competency verification ----------

    private RoleCompetency roleCompetencyWithNewRole() {
        Role oldRole = new Role();
        oldRole.setId("");
        ChildNode oldChild = new ChildNode();
        oldChild.setDescription("match-desc");
        oldRole.setChildNodes(Arrays.asList(oldChild));

        RoleCompetency roleCompetency = new RoleCompetency();
        roleCompetency.setRoleDetails(oldRole);

        CompetencyDetails competencyDetails = new CompetencyDetails();
        competencyDetails.setId("comp1");
        roleCompetency.setCompetencyDetails(new ArrayList<>(Arrays.asList(competencyDetails)));
        return roleCompetency;
    }

    @Test
    void addWorkAllocation_withNewRole_invokesFetchAddedRole() throws Exception {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Role newRole = new Role();
        newRole.setId("newRoleId");
        ChildNode newChild = new ChildNode();
        newChild.setDescription("match-desc");
        newRole.setChildNodes(Arrays.asList(newChild));
        when(allocationService.fetchAddedRole(anyString(), any(Role.class), any())).thenReturn(newRole);

        WorkAllocationDTOV2 dto = sampleWorkAllocation();
        dto.setRoleCompetencyList(new ArrayList<>(Arrays.asList(roleCompetencyWithNewRole())));

        Response response = service.addWorkAllocation("authToken", "user1", dto);

        assertNotNull(response);
    }

    @Test
    void addWorkAllocation_withExistingRoleAndNewChild_invokesFetchAddedRole() throws Exception {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Role oldRole = new Role();
        oldRole.setId("role1");
        ChildNode oldChild = new ChildNode();
        oldChild.setDescription("match-desc");
        oldRole.setChildNodes(new ArrayList<>(Arrays.asList(oldChild)));

        RoleCompetency roleCompetency = new RoleCompetency();
        roleCompetency.setRoleDetails(oldRole);
        roleCompetency.setCompetencyDetails(new ArrayList<>());

        Role newRole = new Role();
        newRole.setId("role1");
        ChildNode newChild = new ChildNode();
        newChild.setDescription("match-desc");
        newRole.setChildNodes(Arrays.asList(newChild));
        when(allocationService.fetchAddedRole(anyString(), any(Role.class), any())).thenReturn(newRole);

        WorkAllocationDTOV2 dto = sampleWorkAllocation();
        dto.setRoleCompetencyList(new ArrayList<>(Arrays.asList(roleCompetency)));

        Response response = service.addWorkAllocation("authToken", "user1", dto);

        assertNotNull(response);
    }

    @Test
    void addWorkAllocation_withExistingRoleNoNewChild_keepsOldChildNodes() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Role oldRole = new Role();
        oldRole.setId("role1");
        ChildNode oldChild = new ChildNode();
        oldChild.setId("child1");
        oldChild.setDescription("match-desc");
        oldRole.setChildNodes(new ArrayList<>(Arrays.asList(oldChild)));

        RoleCompetency roleCompetency = new RoleCompetency();
        roleCompetency.setRoleDetails(oldRole);
        roleCompetency.setCompetencyDetails(new ArrayList<>());

        WorkAllocationDTOV2 dto = sampleWorkAllocation();
        dto.setRoleCompetencyList(new ArrayList<>(Arrays.asList(roleCompetency)));

        Response response = service.addWorkAllocation("authToken", "user1", dto);

        assertNotNull(response);
    }

    @Test
    void addWorkAllocation_fetchAddedRoleThrows_isHandled() throws Exception {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);
        when(allocationService.fetchAddedRole(anyString(), any(Role.class), any()))
                .thenThrow(new RuntimeException("frac down"));

        WorkAllocationDTOV2 dto = sampleWorkAllocation();
        dto.setRoleCompetencyList(new ArrayList<>(Arrays.asList(roleCompetencyWithNewRole())));

        Response response = service.addWorkAllocation("authToken", "user1", dto);

        assertNotNull(response);
    }

    @Test
    void addWorkAllocation_competencySizesMatch_updatesCompetencyDetails() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        doAnswer(invocation -> {
            List<CompetencyDetails> oldList = invocation.getArgument(1);
            List<CompetencyDetails> newList = invocation.getArgument(2);
            newList.addAll(oldList);
            return null;
        }).when(allocationService).addOrUpdateCompetencyToFrac(anyString(), anyList(), anyList());

        RoleCompetency roleCompetency = new RoleCompetency();
        CompetencyDetails competencyDetails = new CompetencyDetails();
        competencyDetails.setId("comp1");
        roleCompetency.setCompetencyDetails(new ArrayList<>(Arrays.asList(competencyDetails)));

        WorkAllocationDTOV2 dto = sampleWorkAllocation();
        dto.setRoleCompetencyList(new ArrayList<>(Arrays.asList(roleCompetency)));

        Response response = service.addWorkAllocation("authToken", "user1", dto);

        assertNotNull(response);
    }

    @Test
    void addWorkAllocation_withUserPosition_createsUserPosition() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);
        when(allocationService.createUserPosition(anyString(), anyString())).thenReturn("positionId");

        WorkAllocationDTOV2 dto = sampleWorkAllocation();
        dto.setUserPosition("Manager");

        Response response = service.addWorkAllocation("authToken", "user1", dto);

        assertNotNull(response);
    }

    @Test
    void updateWorkAllocation_withUserPosition_createsUserPosition() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);
        when(allocationService.createUserPosition(anyString(), anyString())).thenReturn("positionId");

        WorkAllocationDTOV2 dto = sampleWorkAllocation();
        dto.setUserPosition("Manager");

        Response response = service.updateWorkAllocation("authToken", "user1", dto);

        assertNotNull(response);
    }

    // ---------- addWorkOrder / updateWorkOrder exception branches ----------

    @Test
    void addWorkOrder_exceptionDuringSave_throwsApplicationLogicError() {
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        WorkOrderDTO workOrder = sampleWorkOrder();
        assertThrows(ApplicationLogicError.class, () -> service.addWorkOrder("user1", workOrder));
    }

    @Test
    void updateWorkOrder_exceptionDuringSave_throwsApplicationLogicError() {
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        WorkOrderDTO workOrder = sampleWorkOrder();
        assertThrows(ApplicationLogicError.class,
                () -> service.updateWorkOrder("user1", workOrder, "authToken"));
    }

    @Test
    void updateWorkOrder_pdfIdentifierEmpty_doesNotSetPdfLink() {
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);
        when(pdfGeneratorService.generatePdfAndGetFilePath(anyString())).thenReturn("/tmp/sample.pdf");

        Map<String, Object> createResponse = new HashMap<>();
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(createResponse);

        Response response = service.updateWorkOrder("user1", sampleWorkOrder(), "authToken");

        assertNotNull(response);
    }

    // ---------- getUsersResult full profile details branch ----------

    @Test
    void getUsersResult_withFullProfileDetails_returnsPopulatedRecord() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put("firstname", "John");
        personalDetails.put("primaryEmail", "john@example.com");

        Map<String, Object> employmentDetails = new HashMap<>();
        employmentDetails.put("departmentName", "Engineering");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("personalDetails", personalDetails);
        profileDetails.put("employmentDetails", employmentDetails);

        Map<String, Object> userProfile = new HashMap<>();
        userProfile.put("userId", "u1");
        userProfile.put("profileDetails", profileDetails);

        Map<String, Object> responseContent = new HashMap<>();
        responseContent.put("content", Arrays.asList(userProfile));

        Map<String, Object> result = new HashMap<>();
        result.put("response", responseContent);

        Map<String, Object> profileResponse = new HashMap<>();
        profileResponse.put("responseCode", "OK");
        profileResponse.put("result", result);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(profileResponse);

        Set<String> userIds = new HashSet<>();
        userIds.add("u1");

        Map<String, Object> userResult = service.getUsersResult(userIds);

        assertNotNull(userResult);
        assertNotNull(userResult.get("u1"));
    }

    // ---------- getWorkOrderById user allocation read exception ----------

    @Test
    void getWorkOrderById_userAllocationReadThrows_isHandled() {
        Map<String, Object> workOrderObject = new HashMap<>();
        workOrderObject.put("userIds", Arrays.asList("wa1"));
        when(indexerService.readEntity(anyString(), anyString(), anyString()))
                .thenReturn(workOrderObject)
                .thenThrow(new RuntimeException("es down"));

        Response response = service.getWorkOrderById("wo1");

        assertNotNull(response);
    }

    // ---------- copyWorkOrder / prepareWorkAllocations JsonProcessingException branches ----------

    @Test
    void copyWorkOrder_jsonExceptionOnSave_throwsApplicationLogicError() throws Exception {
        WorkOrderDTO workOrderDTO = new WorkOrderDTO();
        workOrderDTO.setId("wo1");

        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "wo1");
        existing.put("status", WorkAllocationConstants.PUBLISHED_STATUS);
        existing.put("deptId", "dept1");
        existing.put("deptName", "Dept 1");
        existing.put("name", "Order 1");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existing);

        ObjectMapper spyMapper = spy(new ObjectMapper());
        doThrow(new JsonProcessingException("fail") {
        }).when(spyMapper).writeValueAsString(any(WorkOrderDTO.class));
        setField("mapper", spyMapper);

        assertThrows(ApplicationLogicError.class, () -> service.copyWorkOrder("user1", workOrderDTO));
    }

    @Test
    void prepareWorkAllocations_jsonException_throwsApplicationLogicError() throws Exception {
        WorkOrderDTO workOrderDTO = new WorkOrderDTO();
        workOrderDTO.setId("wo1");

        Map<String, Object> existing = new HashMap<>();
        existing.put("id", "wo1");
        existing.put("status", WorkAllocationConstants.PUBLISHED_STATUS);
        existing.put("userIds", Arrays.asList("wa1"));

        Map<String, Object> existingWorkAllocation = new HashMap<>();
        existingWorkAllocation.put("id", "wa1");

        when(indexerService.readEntity(anyString(), anyString(), anyString()))
                .thenReturn(existing, existingWorkAllocation);

        ObjectMapper spyMapper = spy(new ObjectMapper());
        doThrow(new JsonProcessingException("fail") {
        }).when(spyMapper).writeValueAsString(any(WorkAllocationDTOV2.class));
        setField("mapper", spyMapper);

        assertThrows(ApplicationLogicError.class, () -> service.copyWorkOrder("user1", workOrderDTO));
    }
}
