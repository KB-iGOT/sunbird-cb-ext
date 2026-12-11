package org.sunbird.org.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.org.service.ExtendedOrgService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExtendedOrgControllerTest {

    @Mock
    private ExtendedOrgService orgService;

    private ExtendedOrgController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new ExtendedOrgController(orgService);
    }

    private SBApiResponse sbResponse(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    @Test
    void createOrg_delegatesToService() throws Exception {
        Map<String, Object> request = new HashMap<>();
        when(orgService.createOrg(anyMap(), anyString())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.createOrg(request, "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(orgService).createOrg(request, "token1");
    }

    @Test
    void updateOrg_delegatesToService() {
        Map<String, Object> request = new HashMap<>();
        when(orgService.update(anyMap(), anyString())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.updateOrg(request, "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(orgService).update(request, "token1");
    }

    @Test
    void listOrg_delegatesToService() {
        when(orgService.listOrg(anyString())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.listOrg();

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void listOrgWithParentMapId_delegatesToService() {
        when(orgService.listOrg("parent1")).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.listOrg("parent1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(orgService).listOrg("parent1");
    }

    @Test
    void orgExtSearch_delegatesToService() throws Exception {
        Map<String, Object> request = new HashMap<>();
        when(orgService.orgExtSearch(anyMap())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.orgExtSearch(request);

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void orgExtSearchV2_delegatesToService() {
        Map<String, Object> request = new HashMap<>();
        when(orgService.orgExtSearchV2(anyMap())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.orgExtSearchV2(request);

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void listAllOrg_delegatesToService() {
        when(orgService.listAllOrg("parent1")).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.listAllOrg("parent1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void updateOrgV2_delegatesToService() {
        Map<String, Object> request = new HashMap<>();
        when(orgService.updateV2(anyMap(), anyString())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.updateOrgV2(request, "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void getNodalOfficer_delegatesToService() {
        when(orgService.getNodalOfficer("org1")).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.getNodalOfficer("org1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(orgService).getNodalOfficer("org1");
    }
}
