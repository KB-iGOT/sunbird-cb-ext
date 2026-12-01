package org.sunbird.cqfassessment.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.cqfassessment.service.CQFAssessmentService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CQFAssessmentControllerTest {

    @Mock
    private CQFAssessmentService cqfAssessmentService;

    private CQFAssessmentController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.initMocks(this);
        controller = new CQFAssessmentController();
        java.lang.reflect.Field field = CQFAssessmentController.class.getDeclaredField("cqfAssessmentService");
        field.setAccessible(true);
        field.set(controller, cqfAssessmentService);
    }

    private SBApiResponse responseWithCode(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    @Test
    void createCQFAssessment_returnsCreatedStatus() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.createCQFAssessment(anyString(), anyMap())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.createCQFAssessment("token", new HashMap<>());

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
    }

    @Test
    void updateCQFAssessment_returnsOkStatus() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.updateCQFAssessment(anyMap(), anyString(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.updateCQFAssessment("token", new HashMap<>(), "assess-1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
        verify(cqfAssessmentService).updateCQFAssessment(anyMap(), eq("token"), eq("assess-1"));
    }

    @Test
    void getCQFAssessment_returnsOkStatus() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.getCQFAssessment(anyString(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.getCQFAssessment("token", "assess-1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
    }

    @Test
    void listCQFAssessments_returnsOkStatus() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.listCQFAssessments(anyString(), anyMap())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.listCQFAssessments("token", new HashMap<>());

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
    }

    @Test
    void readAssessment_editModeNullIsTreatedAsFalse() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.readAssessment(anyString(), anyString(), eq(false), anyString(), anyString()))
                .thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.readAssessment("assess-1", "content-1", "v1", "token", null);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(cqfAssessmentService).readAssessment("assess-1", "token", false, "content-1", "v1");
    }

    @Test
    void readAssessment_editModeTrueIsParsed() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.readAssessment(anyString(), anyString(), eq(true), anyString(), anyString()))
                .thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.readAssessment("assess-1", "content-1", "v1", "token", "true");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(cqfAssessmentService).readAssessment("assess-1", "token", true, "content-1", "v1");
    }

    @Test
    void readAssessment_editModeEmptyStringIsTreatedAsFalse() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.readAssessment(anyString(), anyString(), eq(false), anyString(), anyString()))
                .thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.readAssessment("assess-1", "content-1", "v1", "token", "");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(cqfAssessmentService).readAssessment("assess-1", "token", false, "content-1", "v1");
    }

    @Test
    void submitUserAssessmentV5_editModeTrueIsParsedAndResponseCodePropagated() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.BAD_REQUEST);
        when(cqfAssessmentService.submitCQFAssessment(anyMap(), anyString(), eq(true))).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.submitUserAssessmentV5(new HashMap<>(), "token", "true");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        verify(cqfAssessmentService).submitCQFAssessment(anyMap(), eq("token"), eq(true));
    }

    @Test
    void submitUserAssessmentV5_editModeNullDefaultsToFalse() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.submitCQFAssessment(anyMap(), anyString(), eq(false))).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.submitUserAssessmentV5(new HashMap<>(), "token", null);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(cqfAssessmentService).submitCQFAssessment(anyMap(), eq("token"), eq(false));
    }

    @Test
    void readAssessmentResultV5_returnsServiceResponseCode() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.readCQFAssessmentResult(anyMap(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.readAssessmentResultV5(new HashMap<>(), "token");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
    }

    @Test
    void createCQFQuestionSet_returnsCreatedStatus() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.createCQFQuestionSet(anyString(), anyMap())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.createCQFQuestionSet("token", new HashMap<>());

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
    }

    @Test
    void updateCQFQuestionSet_returnsCreatedStatus() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.updateCQFQuestionSet(anyString(), anyMap())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.updateCQFQuestionSet("token", new HashMap<>());

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertSame(serviceResponse, response.getBody());
    }

    @Test
    void readQuestionList_editModeTrueIsParsedAndResponseCodePropagated() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.BAD_REQUEST);
        when(cqfAssessmentService.readQuestionList(anyMap(), anyString(), eq(true))).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.readQuestionList(new HashMap<>(), "token", "true");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        verify(cqfAssessmentService).readQuestionList(anyMap(), eq("token"), eq(true));
    }

    @Test
    void readQuestionList_editModeNullDefaultsToFalse() {
        SBApiResponse serviceResponse = responseWithCode(HttpStatus.OK);
        when(cqfAssessmentService.readQuestionList(anyMap(), anyString(), eq(false))).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.readQuestionList(new HashMap<>(), "token", null);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(cqfAssessmentService).readQuestionList(anyMap(), eq("token"), eq(false));
    }
}
