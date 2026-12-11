package org.sunbird.workallocation.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.Response;
import org.sunbird.workallocation.model.SearchCriteria;
import org.sunbird.workallocation.model.WorkAllocationDTOV2;
import org.sunbird.workallocation.model.WorkOrderDTO;
import org.sunbird.workallocation.service.AllocationServiceV2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AllocationControllerV2Test {

    @Mock
    private AllocationServiceV2 allocationServiceV2;

    private AllocationControllerV2 controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new AllocationControllerV2(allocationServiceV2);
    }

    @Test
    void addWorkAllocation_prependsBearerAndDelegates() {
        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        Response serviceResponse = new Response();
        when(allocationServiceV2.addWorkAllocation(anyString(), anyString(), any())).thenReturn(serviceResponse);

        ResponseEntity<Response> response = controller.addWorkAllocation("token1", "user1", dto);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(serviceResponse, response.getBody());
        verify(allocationServiceV2).addWorkAllocation("bearer token1", "user1", dto);
    }

    @Test
    void updateWorkAllocation_prependsBearerAndDelegates() {
        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        Response serviceResponse = new Response();
        when(allocationServiceV2.updateWorkAllocation(anyString(), anyString(), any())).thenReturn(serviceResponse);

        ResponseEntity<Response> response = controller.updateWorkAllocation("token1", "user1", dto);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(allocationServiceV2).updateWorkAllocation("bearer token1", "user1", dto);
    }

    @Test
    void addWorkOrder_delegatesToService() {
        WorkOrderDTO dto = new WorkOrderDTO();
        Response serviceResponse = new Response();
        when(allocationServiceV2.addWorkOrder(anyString(), any())).thenReturn(serviceResponse);

        ResponseEntity<Response> response = controller.addWorkOrder("user1", dto);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(allocationServiceV2).addWorkOrder("user1", dto);
    }

    @Test
    void updateWorkOrder_delegatesToService() {
        WorkOrderDTO dto = new WorkOrderDTO();
        Response serviceResponse = new Response();
        when(allocationServiceV2.updateWorkOrder(anyString(), any(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<Response> response = controller.updateWorkOrder("token1", "user1", dto);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(allocationServiceV2).updateWorkOrder("user1", dto, "token1");
    }

    @Test
    void getWorkOrders_delegatesToService() {
        SearchCriteria criteria = new SearchCriteria();
        Response serviceResponse = new Response();
        when(allocationServiceV2.getWorkOrders(any())).thenReturn(serviceResponse);

        ResponseEntity<Response> response = controller.getWorkOrders(criteria);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(allocationServiceV2).getWorkOrders(criteria);
    }

    @Test
    void getWorkOrderById_delegatesToService() throws Exception {
        Response serviceResponse = new Response();
        when(allocationServiceV2.getWorkOrderById(anyString())).thenReturn(serviceResponse);

        ResponseEntity<Response> response = controller.getWorkOrderById("wo1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(allocationServiceV2).getWorkOrderById("wo1");
    }

    @Test
    void getWorkAllocationById_delegatesToService() {
        Response serviceResponse = new Response();
        when(allocationServiceV2.getWorkAllocationById(anyString())).thenReturn(serviceResponse);

        ResponseEntity<Response> response = controller.getWorkAllocationById("alloc1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(allocationServiceV2).getWorkAllocationById("alloc1");
    }

    @Test
    void copyWorkOrder_delegatesToService() {
        WorkOrderDTO dto = new WorkOrderDTO();
        Response serviceResponse = new Response();
        when(allocationServiceV2.copyWorkOrder(anyString(), any())).thenReturn(serviceResponse);

        ResponseEntity<Response> response = controller.copyWorkOrder("user1", dto);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(allocationServiceV2).copyWorkOrder("user1", dto);
    }

    @Test
    void getUserBasicInfo_delegatesToService() throws Exception {
        Response serviceResponse = new Response();
        when(allocationServiceV2.getUserBasicDetails(anyString())).thenReturn(serviceResponse);

        ResponseEntity<Response> response = controller.getUserBasicInfo("user1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(allocationServiceV2).getUserBasicDetails("user1");
    }

    @Test
    void getUserCompetencies_delegatesToService() throws Exception {
        Response serviceResponse = new Response();
        when(allocationServiceV2.getUserCompetencies(anyString())).thenReturn(serviceResponse);

        ResponseEntity<Response> response = controller.getUserCompetencies("user1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(allocationServiceV2).getUserCompetencies("user1");
    }
}
