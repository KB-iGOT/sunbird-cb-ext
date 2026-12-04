package org.sunbird.cbp.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.cbp.service.CbPlanService;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SunbirdApiRequest;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.when;

class CbPlanControllerTest {

    @Mock
    private CbPlanService cbPlanService;

    private CbPlanController controller;

    private SBApiResponse response;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new CbPlanController(cbPlanService);
        response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
    }

    @Test
    void createCbPlan_delegatesAndReturnsResponse() throws Exception {
        when(cbPlanService.createCbPlan(any(SunbirdApiRequest.class), anyString(), anyString())).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.createCbPlan(new SunbirdApiRequest(), "token1", "org1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void updateCbPlan_delegatesAndReturnsResponse() throws Exception {
        when(cbPlanService.updateCbPlan(any(SunbirdApiRequest.class), anyString(), anyString(), anyList())).thenReturn(response);
        List<String> roles = Collections.singletonList("ROLE_ADMIN");

        ResponseEntity<SBApiResponse> result = controller.updateCbPlan(new SunbirdApiRequest(), "token1", "org1", roles);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void publishCbPlan_delegatesAndReturnsResponse() throws Exception {
        when(cbPlanService.publishCbPlan(any(SunbirdApiRequest.class), anyString(), anyString(), anyList())).thenReturn(response);
        List<String> roles = Collections.singletonList("ROLE_ADMIN");

        ResponseEntity<SBApiResponse> result = controller.publishCbPlan(new SunbirdApiRequest(), "token1", "org1", roles);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void retireCbPlan_delegatesAndReturnsResponse() throws Exception {
        when(cbPlanService.retireCbPlan(any(SunbirdApiRequest.class), anyString(), anyString(), anyList())).thenReturn(response);
        List<String> roles = Collections.singletonList("ROLE_ADMIN");

        ResponseEntity<SBApiResponse> result = controller.retireCbPlan(new SunbirdApiRequest(), "token1", "org1", roles);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void readCbPlan_delegatesAndReturnsResponse() throws Exception {
        when(cbPlanService.readCbPlan(anyString(), anyString(), anyString())).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.readCbPlan("plan1", "token1", "org1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void listCBPlan_delegatesAndReturnsResponse() {
        when(cbPlanService.listCbPlan(any(SunbirdApiRequest.class), anyString(), anyString())).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.listCBPlan(new SunbirdApiRequest(), "token1", "org1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void getCBPlanListForUser_delegatesAndReturnsResponse() throws Exception {
        when(cbPlanService.getCBPlanListForUser(anyString(), anyString())).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.getCBPlanListForUser("token1", "org1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void getPrivateCBPlanListForUser_delegatesAndReturnsResponse() throws Exception {
        when(cbPlanService.getCBPlanListForUser(anyString(), anyString(), anyBoolean())).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.getPrivateCBPlanListForUser("user1", "org1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void requestCbplanContent_delegatesAndReturnsResponse() {
        when(cbPlanService.requestCbplanContent(any(SunbirdApiRequest.class), anyString(), anyString())).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.requestCbplanContent(new SunbirdApiRequest(), "token1", "org1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void createCbPlan_errorResponse_returnsErrorStatus() throws Exception {
        SBApiResponse errorResponse = new SBApiResponse();
        errorResponse.setResponseCode(HttpStatus.BAD_REQUEST);
        when(cbPlanService.createCbPlan(any(SunbirdApiRequest.class), anyString(), anyString())).thenReturn(errorResponse);

        ResponseEntity<SBApiResponse> result = controller.createCbPlan(new SunbirdApiRequest(), "token1", "org1");

        assertEquals(HttpStatus.BAD_REQUEST, result.getStatusCode());
    }
}
