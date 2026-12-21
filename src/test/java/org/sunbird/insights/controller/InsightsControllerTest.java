package org.sunbird.insights.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;
import org.sunbird.insights.controller.service.InsightsService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class InsightsControllerTest {

    @Mock
    private InsightsService insightsService;

    private InsightsController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new InsightsController(insightsService);
    }

    private SBApiResponse sbResponse(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    @Test
    void insights_delegatesToService() throws Exception {
        Map<String, Object> request = new HashMap<>();
        when(insightsService.insights(anyMap(), anyString(), eq(Constants.W4)))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.insights(request, "user1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(insightsService).insights(request, "user1", Constants.W4);
    }

    @Test
    void readInsights_delegatesToService() throws Exception {
        Map<String, Object> request = new HashMap<>();
        when(insightsService.readInsightsForOrganisation(anyMap(), anyString()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.readInsights(request, "user1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(insightsService).readInsightsForOrganisation(request, "user1");
    }

    @Test
    void getNationalLearningWeekInsights_delegatesToService() {
        when(insightsService.fetchNationalLearningData()).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.getNationalLearningWeekInsights();

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void getCourseRecommendationsByDesignation_delegatesToService() {
        when(insightsService.getCourseRecommendationsByDesignationV2(anyString()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.getCourseRecommendationsByDesignation("token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(insightsService).getCourseRecommendationsByDesignationV2("token1");
    }

    @Test
    void getStateLearningWeekInsights_delegatesToService() {
        Map<String, Object> request = new HashMap<>();
        when(insightsService.fetchStateLearningData(anyMap())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.getStateLearningWeekInsights(request);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(insightsService).fetchStateLearningData(request);
    }

    @Test
    void landingPageMatrix_delegatesToService() throws Exception {
        when(insightsService.landingPageMatrix()).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.landingPageMatrix();

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void chatbotInsights_delegatesToService() throws Exception {
        Map<String, Object> request = new HashMap<>();
        when(insightsService.insights(anyMap(), anyString(), eq(Constants.W12)))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.chatbotInsights(request, "user1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(insightsService).insights(request, "user1", Constants.W12);
    }
}
