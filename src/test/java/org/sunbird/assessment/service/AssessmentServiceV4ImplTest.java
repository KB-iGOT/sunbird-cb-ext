package org.sunbird.assessment.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.assessment.repo.AssessmentRepository;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AssessmentServiceV4ImplTest {

    @Mock private CbExtServerProperties serverProperties;
    @Mock private Producer kafkaProducer;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private AssessmentUtilServiceV2 assessUtilServ;
    @Mock private ObjectMapper mapper;
    @Mock private AssessmentRepository assessmentRepository;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private ContentService contentService;

    private AssessmentServiceV4Impl service;
    private ObjectMapper realMapper;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new AssessmentServiceV4Impl();
        realMapper = new ObjectMapper();
        setField("serverProperties", serverProperties);
        setField("kafkaProducer", kafkaProducer);
        setField("outboundRequestHandlerService", outboundRequestHandlerService);
        setField("assessUtilServ", assessUtilServ);
        setField("mapper", realMapper);
        setField("assessmentRepository", assessmentRepository);
        setField("accessTokenValidator", accessTokenValidator);
        setField("contentService", contentService);

        when(serverProperties.getAssessmentLevelParams()).thenReturn(Arrays.asList(
                Constants.IDENTIFIER, Constants.PRIMARY_CATEGORY, Constants.EXPECTED_DURATION));
        when(serverProperties.getAssessmentSectionParams()).thenReturn(new ArrayList<>());
        when(serverProperties.getUserAssessmentSubmissionDuration()).thenReturn("120");
        when(serverProperties.getPreEnrollmentAssessmentKey()).thenReturn("preEnrollmentCtx");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = AssessmentServiceV4Impl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private Map<String, Object> buildSection() {
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.IDENTIFIER, "section1");
        section.put(Constants.MAX_QUESTIONS, 2);
        List<Map<String, Object>> questions = new ArrayList<>();
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        questions.add(q1);
        section.put(Constants.CHILDREN, questions);
        return section;
    }

    private Map<String, Object> buildHierarchy(String primaryCategory) {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.IDENTIFIER, "assess1");
        detail.put(Constants.PRIMARY_CATEGORY, primaryCategory);
        detail.put(Constants.EXPECTED_DURATION, 300);
        List<Map<String, Object>> sections = new ArrayList<>();
        sections.add(buildSection());
        detail.put(Constants.CHILDREN, sections);
        return detail;
    }

    // ---------- retakeAssessment ----------

    @Test
    void retakeAssessment_userIdNull_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.retakeAssessment("assess1", "token1", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void retakeAssessment_hierarchyEmpty_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.retakeAssessment("assess1", "token1", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_HIERARCHY_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void retakeAssessment_preEnrollmentContext_returnsAllowedOneAttempt() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.CONTEXT_CATEGORY_TAG, "preEnrollmentCtx");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(detail);

        SBApiResponse response = service.retakeAssessment("assess1", "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.TOTAL_RETAKE_ATTEMPTS_ALLOWED));
        assertEquals(0, response.getResult().get(Constants.RETAKE_ATTEMPTS_CONSUMED));
    }

    @Test
    void retakeAssessment_nonPreEnrollment_retakeVerificationDisabled_consumedZero() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.MAX_ASSESSMENT_RETAKE_ATTEMPTS, 5);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(detail);
        when(serverProperties.isAssessmentRetakeCountVerificationEnabled()).thenReturn(false);

        SBApiResponse response = service.retakeAssessment("assess1", "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(5, response.getResult().get(Constants.TOTAL_RETAKE_ATTEMPTS_ALLOWED));
        assertEquals(0, response.getResult().get(Constants.RETAKE_ATTEMPTS_CONSUMED));
    }

    // ---------- readAssessment ----------

    @Test
    void readAssessment_userIdNull_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.readAssessment("assess1", "token1", false, null);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readAssessment_hierarchyEmpty_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.readAssessment("assess1", "token1", false, null);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readAssessment_editMode_returnsQuestionSetDirectly() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.fetchHierarchyFromAssessServc(anyString(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));

        SBApiResponse response = service.readAssessment("assess1", "token1", true, "ctx1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_firstTimeRead_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(new ArrayList<>());
        when(assessUtilServ.validateContextLocking(anyMap(), any(), any(), anyString())).thenReturn("");
        when(assessmentRepository.addUserAssesmentDataToDB(anyString(), anyString(), any(), any(), anyMap(), anyString()))
                .thenReturn(true);

        SBApiResponse response = service.readAssessment("assess1", "token1", false, null);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_exceptionDuringRead_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenThrow(new RuntimeException("cache down"));

        SBApiResponse response = service.readAssessment("assess1", "token1", false, null);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- readQuestionList ----------

    @Test
    void readQuestionList_userIdNull_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.readQuestionList(new HashMap<>(), "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void readQuestionList_missingAssessmentId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.readQuestionList(new HashMap<>(), "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_ID_KEY_IS_NOT_PRESENT_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_editMode_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1", "q2"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.filterQuestionMapDetail(any(), any())).thenReturn(new HashMap<>());

        SBApiResponse response = service.readQuestionList(requestBody, "token1", true);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> questions = (List<?>) response.getResult().get(Constants.QUESTIONS);
        assertEquals(2, questions.size());
    }

    // ---------- submitAssessment (not implemented) ----------

    @Test
    void submitAssessment_returnsNotImplemented() {
        SBApiResponse response = service.submitAssessment(new HashMap<>(), "token1");

        assertEquals(HttpStatus.NOT_IMPLEMENTED, response.getResponseCode());
    }

    // ---------- readAssessmentResultV4 ----------

    @Test
    void readAssessmentResultV4_userIdNull_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.readAssessmentResultV4(new HashMap<>(), "token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readAssessmentResultV4_invalidRequest_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.readAssessmentResultV4(new HashMap<>(), "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void readAssessmentResultV4_noExistingData_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        requestBody.put(Constants.BATCH_ID, "batch1");
        requestBody.put(Constants.COURSE_ID, "course1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestBody);

        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.readAssessmentResultV4(request, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ASSESSMENT_DATA_NOT_PRESENT, response.getParams().getErrmsg());
    }

    @Test
    void readAssessmentResultV4_notSubmitted_returnsInProgress() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        requestBody.put(Constants.BATCH_ID, "batch1");
        requestBody.put(Constants.COURSE_ID, "course1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestBody);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        existingData.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        SBApiResponse response = service.readAssessmentResultV4(request, "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertTrue((Boolean) response.getResult().get(Constants.STATUS_IS_IN_PROGRESS));
    }

    // ---------- submitAssessmentAsync ----------

    @Test
    void submitAssessmentAsync_userIdNull_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.submitAssessmentAsync(new HashMap<>(), "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void submitAssessmentAsync_missingIdentifier_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.submitAssessmentAsync(new HashMap<>(), "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_ASSESSMENT_ID, response.getParams().getErrmsg());
    }

    // ---------- handleAssessmentSubmitRequest (void) ----------

    @Test
    void handleAssessmentSubmitRequest_hierarchyEmpty_doesNotThrow() {
        Map<String, Object> asyncRequest = new HashMap<>();
        asyncRequest.put(Constants.USER_ID_CONSTANT, "user1");
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        asyncRequest.put(Constants.REQUEST, submitRequest);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), any()))
                .thenReturn(new HashMap<>());

        service.handleAssessmentSubmitRequest(asyncRequest, false, "token1");
        // Early-return branch for empty hierarchy was exercised: the flow must not proceed
        // to read the user's submitted assessment records.
        verify(assessUtilServ, never()).readUserSubmittedAssessmentRecords(anyString(), anyString());
    }

    @Test
    void handleAssessmentSubmitRequest_noExistingData_doesNotThrow() {
        Map<String, Object> asyncRequest = new HashMap<>();
        asyncRequest.put(Constants.USER_ID_CONSTANT, "user1");
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        asyncRequest.put(Constants.REQUEST, submitRequest);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), any()))
                .thenReturn(buildHierarchy("QUML Assessment"));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(new ArrayList<>());

        service.handleAssessmentSubmitRequest(asyncRequest, false, "token1");

        verify(assessUtilServ).readUserSubmittedAssessmentRecords("user1", "assess1");
    }

    // ---------- readWheebox ----------

    @Test
    void readWheebox_userIdNull_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.readWheebox("token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readWheebox_success_returnsResponseResult() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> wheeboxResult = new HashMap<>();
        wheeboxResult.put("score", 10);
        when(assessUtilServ.fetchWheebox("user1")).thenReturn(wheeboxResult);

        SBApiResponse response = service.readWheebox("token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.RESPONSE));
    }
}
