package org.sunbird.assessment.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.assessment.dto.AssessmentSubmissionDTO;
import org.sunbird.assessment.service.AssessmentService;
import org.sunbird.assessment.service.AssessmentServiceV2;
import org.sunbird.assessment.service.AssessmentServiceV4;
import org.sunbird.assessment.service.AssessmentServiceV5;
import org.sunbird.common.model.SBApiResponse;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AssessmentControllerTest {

    @Mock private AssessmentService assessmentService;
    @Mock private AssessmentServiceV2 assessmentServiceV2;
    @Mock private AssessmentServiceV4 assessmentServiceV4;
    @Mock private AssessmentServiceV5 assessmentServiceV5;

    private AssessmentController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.initMocks(this);
        controller = new AssessmentController();
        setField("assessmentService", assessmentService);
        setField("assessmentServiceV2", assessmentServiceV2);
        setField("assessmentServiceV4", assessmentServiceV4);
        setField("assessmentServiceV5", assessmentServiceV5);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = AssessmentController.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(controller, value);
    }

    private SBApiResponse sbResponse(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    @Test
    void submitAssessment_delegatesToAssessmentService() throws Exception {
        Map<String, Object> result = new HashMap<>();
        result.put("k", "v");
        AssessmentSubmissionDTO dto = new AssessmentSubmissionDTO();
        when(assessmentService.submitAssessment(anyString(), any(AssessmentSubmissionDTO.class), anyString()))
                .thenReturn(result);

        ResponseEntity<Map<String, Object>> response =
                controller.submitAssessment(dto, "user1", "root1");

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertEquals(result, response.getBody());
        verify(assessmentService).submitAssessment("root1", dto, "user1");
    }

    @Test
    void getAssessmentByContentUser_delegatesToAssessmentService() throws Exception {
        Map<String, Object> result = new HashMap<>();
        when(assessmentService.getAssessmentByContentUser(anyString(), anyString(), anyString())).thenReturn(result);

        ResponseEntity<Map<String, Object>> response =
                controller.getAssessmentByContentUser("course1", "user1", "root1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(result, response.getBody());
        verify(assessmentService).getAssessmentByContentUser("root1", "course1", "user1");
    }

    @Test
    void submitUserAssessment_delegatesToAssessmentService() throws Exception {
        Map<String, Object> result = new HashMap<>();
        AssessmentSubmissionDTO dto = new AssessmentSubmissionDTO();
        when(assessmentService.submitAssessment(anyString(), any(AssessmentSubmissionDTO.class), anyString()))
                .thenReturn(result);

        ResponseEntity<Map<String, Object>> response =
                controller.submitUserAssessment(dto, "user1", "root1");

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        verify(assessmentService).submitAssessment("root1", dto, "user1");
    }

    @Test
    void getUserAssessmentByContent_delegatesToAssessmentService() throws Exception {
        Map<String, Object> result = new HashMap<>();
        when(assessmentService.getAssessmentByContentUser(anyString(), anyString(), anyString())).thenReturn(result);

        ResponseEntity<Map<String, Object>> response =
                controller.getUserAssessmentByContent("course1", "user1", "root1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentService).getAssessmentByContentUser("root1", "course1", "user1");
    }

    @Test
    void getAssessmentContent_delegatesToAssessmentService() throws Exception {
        Map<String, Object> result = new HashMap<>();
        when(assessmentService.getAssessmentContent(anyString(), anyString())).thenReturn(result);

        ResponseEntity<Map<String, Object>> response =
                controller.getAssessmentContent("course1", "assessment1", "root1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentService).getAssessmentContent("course1", "assessment1");
    }

    @Test
    void submitUserAssessmentV3_nullEditMode_passesFalse() throws Exception {
        when(assessmentServiceV2.submitAssessment(anyMap(), anyString(), eq(false)))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.submitUserAssessmentV3(new HashMap<>(), "token1", null);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV2).submitAssessment(anyMap(), eq("token1"), eq(false));
    }

    @Test
    void submitUserAssessmentV3_editModeTrue_passesTrue() throws Exception {
        when(assessmentServiceV2.submitAssessment(anyMap(), anyString(), eq(true)))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.submitUserAssessmentV3(new HashMap<>(), "token1", "true");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV2).submitAssessment(anyMap(), eq("token1"), eq(true));
    }

    @Test
    void readAssessment_delegatesToAssessmentServiceV2() throws Exception {
        when(assessmentServiceV2.readAssessment(anyString(), anyString())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.readAssessment("assessment1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV2).readAssessment("assessment1", "token1");
    }

    @Test
    void readQuestionList_delegatesToAssessmentServiceV2() throws Exception {
        when(assessmentServiceV2.readQuestionList(anyMap(), anyString())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.readQuestionList(new HashMap<>(), "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV2).readQuestionList(anyMap(), eq("token1"));
    }

    @Test
    void retakeAssessment_delegatesToAssessmentServiceV2() throws Exception {
        when(assessmentServiceV2.retakeAssessment(anyString(), anyString())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.retakeAssessment("assessment1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV2).retakeAssessment("assessment1", "token1");
    }

    @Test
    void submitUserAssessmentV4_nullEditMode_passesFalse() {
        when(assessmentServiceV4.submitAssessmentAsync(anyMap(), anyString(), eq(false)))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.submitUserAssessmentV4(new HashMap<>(), "token1", null);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV4).submitAssessmentAsync(anyMap(), eq("token1"), eq(false));
    }

    @Test
    void submitUserAssessmentV4_editModeTrue_passesTrue() {
        when(assessmentServiceV4.submitAssessmentAsync(anyMap(), anyString(), eq(true)))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.submitUserAssessmentV4(new HashMap<>(), "token1", "true");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV4).submitAssessmentAsync(anyMap(), eq("token1"), eq(true));
    }

    @Test
    void readAssessmentV4_delegatesWithEditAndParentContext() {
        when(assessmentServiceV4.readAssessment(anyString(), anyString(), anyBoolean(), anyString()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response =
                controller.readAssessmentV4("assessment1", "token1", "true", "parent1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV4).readAssessment("assessment1", "token1", true, "parent1");
    }

    @Test
    void readQuestionListV4_delegatesWithEdit() {
        when(assessmentServiceV4.readQuestionList(anyMap(), anyString(), anyBoolean()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.readQuestionListV4(new HashMap<>(), "token1", "false");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV4).readQuestionList(anyMap(), eq("token1"), eq(false));
    }

    @Test
    void retakeAssessmentV4_delegatesWithEdit() {
        when(assessmentServiceV4.retakeAssessment(anyString(), anyString(), anyBoolean()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.retakeAssessmentV4("assessment1", "token1", "true");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV4).retakeAssessment("assessment1", "token1", true);
    }

    @Test
    void readAssessmentResultV4_delegatesToAssessmentServiceV4() {
        when(assessmentServiceV4.readAssessmentResultV4(anyMap(), anyString())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.readAssessmentResultV4(new HashMap<>(), "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV4).readAssessmentResultV4(anyMap(), eq("token1"));
    }

    @Test
    void readWheebox_delegatesToAssessmentServiceV4() {
        when(assessmentServiceV4.readWheebox(anyString())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.readWheebox("token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV4).readWheebox("token1");
    }

    @Test
    void readAssessmentV5_delegatesWithEditAndParentContext() {
        when(assessmentServiceV5.readAssessment(anyString(), anyString(), anyBoolean(), anyString()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response =
                controller.readAssessmentV5("assessment1", "token1", "true", "parent1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV5).readAssessment("assessment1", "token1", true, "parent1");
    }

    @Test
    void readQuestionListV5_delegatesWithEdit() {
        when(assessmentServiceV5.readQuestionList(anyMap(), anyString(), anyBoolean()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.readQuestionListV5(new HashMap<>(), "token1", null);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV5).readQuestionList(anyMap(), eq("token1"), eq(false));
    }

    @Test
    void submitUserAssessmentV5_delegatesWithEdit() {
        when(assessmentServiceV5.submitAssessmentAsync(anyMap(), anyString(), anyBoolean()))
                .thenReturn(sbResponse(HttpStatus.CREATED));

        ResponseEntity<SBApiResponse> response =
                controller.submitUserAssessmentV5(new HashMap<>(), "token1", "true");

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        verify(assessmentServiceV5).submitAssessmentAsync(anyMap(), eq("token1"), eq(true));
    }

    @Test
    void retakeAssessmentV5_delegatesWithEdit() {
        when(assessmentServiceV5.retakeAssessment(anyString(), anyString(), anyBoolean()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.retakeAssessmentV5("assessment1", "token1", "false");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV5).retakeAssessment("assessment1", "token1", false);
    }

    @Test
    void readAssessmentResultV5_delegatesToAssessmentServiceV5() {
        when(assessmentServiceV5.readAssessmentResultV5(anyMap(), anyString())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.readAssessmentResultV5(new HashMap<>(), "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV5).readAssessmentResultV5(anyMap(), eq("token1"));
    }

    @Test
    void saveUserAssessmentV5_delegatesWithEdit() {
        when(assessmentServiceV5.saveAssessmentAsync(anyMap(), anyString(), anyBoolean()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.saveUserAssessmentV5(new HashMap<>(), "token1", "true");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV5).saveAssessmentAsync(anyMap(), eq("token1"), eq(true));
    }

    @Test
    void readSavePointV5_delegatesWithEdit() {
        when(assessmentServiceV5.readAssessmentSavePoint(anyString(), anyString(), anyBoolean()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.readSavePointV5("assessment1", "token1", "true");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV5).readAssessmentSavePoint("assessment1", "token1", true);
    }

    @Test
    void autoPublish_delegatesToAssessmentServiceV5() {
        when(assessmentServiceV5.autoPublish(anyString(), anyString())).thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.autoPublish("assessment1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(assessmentServiceV5).autoPublish("assessment1", "token1");
    }

    @Test
    void submitUserAssessmentV6_delegatesWithEdit() {
        when(assessmentServiceV5.submitAssessmentAsyncV6(anyMap(), anyString(), anyBoolean()))
                .thenReturn(sbResponse(HttpStatus.CREATED));

        ResponseEntity<SBApiResponse> response =
                controller.submitUserAssessmentV6(new HashMap<>(), "token1", "true");

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertNotNull(response.getBody());
        verify(assessmentServiceV5).submitAssessmentAsyncV6(anyMap(), eq("token1"), eq(true));
    }
}
