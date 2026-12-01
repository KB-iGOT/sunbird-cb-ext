package org.sunbird.searchby.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.FracApiResponse;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.ProjectUtil;
import org.sunbird.searchby.model.CompetencyInfo;
import org.sunbird.searchby.model.ProviderInfo;
import org.sunbird.searchby.service.SearchByService;
import org.sunbird.workallocation.model.FracStatusInfo;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class SearchByControllerTest {

    @Mock private SearchByService searchByService;

    private SearchByController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new SearchByController();
        java.lang.reflect.Field field = SearchByController.class.getDeclaredField("searchByService");
        field.setAccessible(true);
        field.set(controller, searchByService);
    }

    @Test
    void browseByCompetency_returnsOkWithCompetencies() throws Exception {
        when(searchByService.getCompetencyDetails(anyString()))
                .thenReturn(Collections.singletonList(new CompetencyInfo()));

        ResponseEntity<?> result = controller.browseByCompetency("token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void browseByProvider_returnsOkWithProviders() throws Exception {
        when(searchByService.getProviderDetails(anyString()))
                .thenReturn(Collections.singletonList(new ProviderInfo()));

        ResponseEntity<?> result = controller.browseByProvider("token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void listPositions_returnsStatusFromServiceResponse() {
        FracApiResponse response = new FracApiResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(HttpStatus.OK.value());
        response.setStatusInfo(statusInfo);
        when(searchByService.listPositions(anyString())).thenReturn(response);

        ResponseEntity<?> result = controller.listPositions("token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void listPositions_returnsInternalServerErrorStatus() {
        FracApiResponse response = new FracApiResponse();
        FracStatusInfo statusInfo = new FracStatusInfo();
        statusInfo.setStatusCode(HttpStatus.INTERNAL_SERVER_ERROR.value());
        response.setStatusInfo(statusInfo);
        when(searchByService.listPositions(anyString())).thenReturn(response);

        ResponseEntity<?> result = controller.listPositions("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getStatusCode());
    }

    @Test
    void listOfCompetenciesByOrg_returnsOkWithResponse() {
        SBApiResponse response = ProjectUtil.createDefaultResponse("api.org.competency.search");
        when(searchByService.listCompetenciesByOrg(anyString(), anyString())).thenReturn(response);

        ResponseEntity<?> result = controller.listOfCompetenciesByOrg("org1", "token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void browseByCompetencyV2_returnsResponseCodeFromService() {
        SBApiResponse response = ProjectUtil.createDefaultResponse("api.competency.v6.details");
        response.setResponseCode(HttpStatus.OK);
        when(searchByService.getCompetencyDetailsV2()).thenReturn(response);

        ResponseEntity<?> result = controller.browseByCompetencyV2();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }
}
