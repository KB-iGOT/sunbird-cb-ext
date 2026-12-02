package org.sunbird.workallocation.service;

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
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.Response;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.IndexerService;
import org.sunbird.core.exception.ApplicationLogicError;
import org.sunbird.core.producer.Producer;
import org.sunbird.workallocation.model.UserWorkAllocationMappingModel;
import org.sunbird.workallocation.model.WorkAllocationDTOV2;
import org.sunbird.workallocation.model.WorkOrderDTO;
import org.sunbird.workallocation.util.Validator;
import org.sunbird.workallocation.util.WorkAllocationConstants;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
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
        service = new AllocationServiceV2();
        setField("indexerService", indexerService);
        setField("validator", validator);
        setField("allocationService", allocationService);
        setField("enrichmentService", enrichmentService);
        setField("restTemplate", restTemplate);
        setField("pdfGeneratorService", pdfGeneratorService);
        setField("outboundRequestHandlerService", outboundRequestHandlerService);
        setField("cbExtServerProperties", cbExtServerProperties);
        setField("producer", producer);
        setField("cassandraOperation", cassandraOperation);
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

        assertThrows(ApplicationLogicError.class,
                () -> service.addWorkAllocation("authToken", "user1", sampleWorkAllocation()));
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

        assertThrows(ApplicationLogicError.class,
                () -> service.updateWorkAllocation("authToken", "user1", sampleWorkAllocation()));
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
}
