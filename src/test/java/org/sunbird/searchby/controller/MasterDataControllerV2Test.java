package org.sunbird.searchby.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.searchby.service.MasterDataServiceImpl;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class MasterDataControllerV2Test {

    @Mock
    private MasterDataServiceImpl masterDataService;

    private MasterDataControllerV2 controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new MasterDataControllerV2(masterDataService);
    }

    @Test
    void getDeptPositionsList_success_returnsResponseWithServiceCode() {
        SBApiResponse apiResponse = new SBApiResponse();
        apiResponse.setResponseCode(HttpStatus.OK);
        when(masterDataService.getDeptPositions(anyString())).thenReturn(apiResponse);

        ResponseEntity<?> response = controller.getDeptPositionsList("org1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(apiResponse, response.getBody());
    }

    @Test
    void getDeptPositionsList_emptyOrgId_returnsBadRequest() {
        SBApiResponse apiResponse = new SBApiResponse();
        apiResponse.setResponseCode(HttpStatus.BAD_REQUEST);
        when(masterDataService.getDeptPositions(anyString())).thenReturn(apiResponse);

        ResponseEntity<?> response = controller.getDeptPositionsList("");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void retrieveDeptPositionByAdmin_success_returnsResponseWithServiceCode() {
        SBApiResponse apiResponse = new SBApiResponse();
        apiResponse.setResponseCode(HttpStatus.OK);
        when(masterDataService.retrieveDeptPositionByAdmin(anyMap())).thenReturn(apiResponse);

        Map<String, Object> request = new HashMap<>();
        ResponseEntity<?> response = controller.retrieveDeptPositionByAdmin(request);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(apiResponse, response.getBody());
    }
}
