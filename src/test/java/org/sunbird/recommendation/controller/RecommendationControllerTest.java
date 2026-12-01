package org.sunbird.recommendation.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.ProjectUtil;
import org.sunbird.recommendation.dto.RecommendationDto;
import org.sunbird.recommendation.service.RecommendationService;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class RecommendationControllerTest {

    @Mock private RecommendationService recommendationService;

    private RecommendationController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new RecommendationController();
        java.lang.reflect.Field field = RecommendationController.class.getDeclaredField("recommendationService");
        field.setAccessible(true);
        field.set(controller, recommendationService);
    }

    @Test
    void getRecommendations_returnsResponseFromService() {
        SBApiResponse response = ProjectUtil.createDefaultResponse("api.course.recommendation.read");
        response.setResponseCode(HttpStatus.OK);
        when(recommendationService.getRecommendations(anyString())).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.getRecommendations("user1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void saveRecommendations_returnsResponseFromService() {
        SBApiResponse response = ProjectUtil.createDefaultResponse("api.course.recommendation.save");
        response.setResponseCode(HttpStatus.BAD_REQUEST);
        when(recommendationService.saveRecommendations(any(RecommendationDto.class))).thenReturn(response);

        RecommendationDto dto = new RecommendationDto("user1", Collections.singletonList("c1"));
        ResponseEntity<SBApiResponse> result = controller.saveRecommendations(dto);

        assertEquals(HttpStatus.BAD_REQUEST, result.getStatusCode());
        assertEquals(response, result.getBody());
    }
}
