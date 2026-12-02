package org.sunbird.assessment.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.assessment.repo.AssessmentRepository;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class AssessmentServiceV2ImplTest {

    @Mock private AssessmentUtilServiceV2 assessUtilServ;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private Producer kafkaProducer;
    @Mock private AssessmentRepository assessmentRepository;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private AccessTokenValidator accessTokenValidator;

    private AssessmentServiceV2Impl service;
    private ObjectMapper realMapper;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new AssessmentServiceV2Impl();
        realMapper = new ObjectMapper();
        setField("assessUtilServ", assessUtilServ);
        setField("serverProperties", serverProperties);
        setField("kafkaProducer", kafkaProducer);
        setField("assessmentRepository", assessmentRepository);
        setField("redisCacheMgr", redisCacheMgr);
        setField("outboundRequestHandlerService", outboundRequestHandlerService);
        setField("mapper", realMapper);
        setField("accessTokenValidator", accessTokenValidator);

        when(serverProperties.getAssessmentLevelParams()).thenReturn(Arrays.asList(
                Constants.IDENTIFIER, Constants.PRIMARY_CATEGORY, Constants.EXPECTED_DURATION,
                Constants.MAX_ASSESSMENT_RETAKE_ATTEMPTS, Constants.CONTEXT_CATEGORY_TAG));
        when(serverProperties.getAssessmentSectionParams()).thenReturn(new ArrayList<>());
        when(serverProperties.getUserAssessmentSubmissionDuration()).thenReturn("120");
        when(serverProperties.getPreEnrollmentAssessmentKey()).thenReturn("preEnrollmentCtx");
        when(serverProperties.getAssessmentSubmitTopic()).thenReturn("assessment-submit-topic");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = AssessmentServiceV2Impl.class.getDeclaredField(name);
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
        Map<String, Object> q2 = new HashMap<>();
        q2.put(Constants.IDENTIFIER, "q2");
        questions.add(q1);
        questions.add(q2);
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

    // ---------- readAssessment ----------

    @Test
    void readAssessment_userIdNull_returnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void readAssessment_hierarchyReadFails_returnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(assessUtilServ.getReadHierarchyApiResponse(anyString(), anyString()))
                .thenThrow(new RuntimeException("downstream read failed"));

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void readAssessment_firstTimeRead_cachedHierarchy_returnsOk() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(detail));
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1"))
                .thenReturn(new ArrayList<>());
        when(assessmentRepository.addUserAssesmentDataToDB(
                org.mockito.ArgumentMatchers.eq("user1"), org.mockito.ArgumentMatchers.eq("assess1"),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.anyMap(), anyString())).thenReturn(true);

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_practiceQuestionSet_returnsOk() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = buildHierarchy(Constants.PRACTICE_QUESTION_SET);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(detail));

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    // ---------- readQuestionList ----------

    @Test
    void readQuestionList_userIdNull_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        Map<String, Object> requestBody = new HashMap<>();
        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void readQuestionList_missingAssessmentId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_ID_KEY_IS_NOT_PRESENT_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_emptyIdentifierList_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    // ---------- retakeAssessment ----------

    @Test
    void retakeAssessment_userIdNull_returnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.retakeAssessment("assess1", "token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void retakeAssessment_preEnrollmentContext_returnsAllowedOneAttempt() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1"))
                .thenReturn(new ArrayList<>());
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.CONTEXT_CATEGORY_TAG, "preEnrollmentCtx");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(detail));

        SBApiResponse response = service.retakeAssessment("assess1", "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.TOTAL_RETAKE_ATTEMPTS_ALLOWED));
        assertEquals(0, response.getResult().get(Constants.RETAKE_ATTEMPTS_CONSUMED));
    }

    @Test
    void retakeAssessment_nonPreEnrollment_countsConsumedAttempts() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> attempt1 = new HashMap<>();
        attempt1.put(Constants.SUBMIT_ASSESSMENT_RESPONSE, "resp1");
        existingData.add(attempt1);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.MAX_ASSESSMENT_RETAKE_ATTEMPTS, 3);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(detail));

        SBApiResponse response = service.retakeAssessment("assess1", "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(3, response.getResult().get(Constants.TOTAL_RETAKE_ATTEMPTS_ALLOWED));
        assertEquals(1, response.getResult().get(Constants.RETAKE_ATTEMPTS_CONSUMED));
    }

    // ---------- submitAssessment ----------

    @Test
    void submitAssessment_userIdNull_returnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        Map<String, Object> submitRequest = new HashMap<>();
        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void submitAssessment_missingIdentifier_returnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> submitRequest = new HashMap<>();
        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_ASSESSMENT_ID, response.getParams().getErrmsg());
    }

    // ---------- createResponseMapWithProperStructure ----------

    @Test
    void createResponseMapWithProperStructure_withResultMap_populatesAllFields() {
        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.OBJECT_TYPE, "Section");
        hierarchySection.put(Constants.PRIMARY_CATEGORY, "QUML");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);

        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.RESULT, 80.0);
        resultMap.put(Constants.TOTAL, 5);
        resultMap.put(Constants.BLANK, 0);
        resultMap.put(Constants.CORRECT, 4);
        resultMap.put(Constants.INCORRECT, 1);

        Map<String, Object> result = service.createResponseMapWithProperStructure(hierarchySection, resultMap);

        assertEquals(80.0, (Double) result.get(Constants.RESULT));
        assertTrue((Boolean) result.get(Constants.PASS));
    }

    @Test
    void createResponseMapWithProperStructure_emptyResultMap_usesChildNodesFallback() {
        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        hierarchySection.put(Constants.CHILDREN, Arrays.asList("q1", "q2", "q3"));

        Map<String, Object> result = service.createResponseMapWithProperStructure(hierarchySection, new HashMap<>());

        assertEquals(0.0, (Double) result.get(Constants.RESULT));
        assertFalse((Boolean) result.get(Constants.PASS));
        assertEquals(3, result.get(Constants.TOTAL));
    }
}
