package org.sunbird.searchby.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.FracApiResponse;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;
import org.sunbird.searchby.service.MasterDataServiceImpl;
import org.sunbird.workallocation.model.FracStatusInfo;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

class MasterDataControllerTest {

    @Mock
    private MasterDataServiceImpl masterDataService;

    private MasterDataController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new MasterDataController(masterDataService);
    }

    @Test
    void getPositionsList_success() {
        FracApiResponse response = new FracApiResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(200);
        response.setStatusInfo(statusInfo);
        when(masterDataService.getListPositions()).thenReturn(response);

        ResponseEntity<?> result = controller.getPositionsList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void getPositionsList_failure() {
        FracApiResponse response = new FracApiResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(500);
        response.setStatusInfo(statusInfo);
        when(masterDataService.getListPositions()).thenReturn(response);

        ResponseEntity<?> result = controller.getPositionsList();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getStatusCode());
    }

    @Test
    void getLanguagesList_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        data.put("lang", "en");
        when(masterDataService.getMasterDataByType(Constants.LANGUAGES)).thenReturn(data);

        ResponseEntity<?> result = controller.getLanguagesList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void getNationalitiesList_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        when(masterDataService.getMasterDataByType(Constants.NATIONALITY)).thenReturn(data);

        ResponseEntity<?> result = controller.getNationalitiesList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void getCountriesList_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        when(masterDataService.getMasterDataByType(Constants.COUNTRIES)).thenReturn(data);

        ResponseEntity<?> result = controller.getCountriesList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void getIndustriesList_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        when(masterDataService.getMasterDataByType(Constants.INDUSTRIES)).thenReturn(data);

        ResponseEntity<?> result = controller.getIndustriesList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void getGraduationsList_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        when(masterDataService.getMasterDataByType(Constants.GRADUATIONS)).thenReturn(data);

        ResponseEntity<?> result = controller.getGraduationsList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void getPostGraduationsList_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        when(masterDataService.getMasterDataByType(Constants.POST_GRADUATIONS)).thenReturn(data);

        ResponseEntity<?> result = controller.getPostGraduationsList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void getProfilePageMetaData_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        when(masterDataService.getProfilePageMetaData()).thenReturn(data);

        ResponseEntity<?> result = controller.getProfilePageMetaData();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void getMinistriesList_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        when(masterDataService.getMasterDataByType(Constants.MINISTRIES)).thenReturn(data);

        ResponseEntity<?> result = controller.getMinistriesList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void getCadreList_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        when(masterDataService.getMasterDataByType(Constants.CADRE)).thenReturn(data);

        ResponseEntity<?> result = controller.getCadreList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void getServiceList_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        when(masterDataService.getMasterDataByType(Constants.SERVICE)).thenReturn(data);

        ResponseEntity<?> result = controller.getServiceList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void getDesignationList_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        when(masterDataService.getMasterDataByType(Constants.DESIGNATIONS)).thenReturn(data);

        ResponseEntity<?> result = controller.getDesignationList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void getGradePayList_delegatesToService() {
        Map<String, Object> data = new HashMap<>();
        when(masterDataService.getMasterDataByType(Constants.GRADE_PAY)).thenReturn(data);

        ResponseEntity<?> result = controller.getGradePayList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(data, result.getBody());
    }

    @Test
    void upsertMasterData_success() {
        Map<String, Object> request = new HashMap<>();
        request.put("type", Constants.LANGUAGES);
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        when(masterDataService.upsertMasterData(anyMap())).thenReturn(response);

        ResponseEntity<?> result = controller.upsertMasterData(request);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertNotNull(result.getBody());
    }

    @Test
    void upsertMasterData_failure() {
        Map<String, Object> request = new HashMap<>();
        request.put("type", "unknown");
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.BAD_REQUEST);
        when(masterDataService.upsertMasterData(eq(request))).thenReturn(response);

        ResponseEntity<?> result = controller.upsertMasterData(request);

        assertEquals(HttpStatus.BAD_REQUEST, result.getStatusCode());
    }
}
