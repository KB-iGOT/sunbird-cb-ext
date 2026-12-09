package org.sunbird.assessment.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.Gson;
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
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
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
    void setUp() {
        MockitoAnnotations.openMocks(this);
        realMapper = new ObjectMapper();
        service = new AssessmentServiceV2Impl(assessUtilServ, serverProperties, kafkaProducer, assessmentRepository,
                redisCacheMgr, outboundRequestHandlerService, realMapper, accessTokenValidator);

        when(serverProperties.getAssessmentLevelParams()).thenReturn(Arrays.asList(
                Constants.IDENTIFIER, Constants.PRIMARY_CATEGORY, Constants.EXPECTED_DURATION,
                Constants.MAX_ASSESSMENT_RETAKE_ATTEMPTS, Constants.CONTEXT_CATEGORY_TAG));
        when(serverProperties.getAssessmentSectionParams()).thenReturn(new ArrayList<>());
        when(serverProperties.getUserAssessmentSubmissionDuration()).thenReturn("120");
        when(serverProperties.getPreEnrollmentAssessmentKey()).thenReturn("preEnrollmentCtx");
        when(serverProperties.getAssessmentSubmitTopic()).thenReturn("assessment-submit-topic");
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
    void readAssessment_userIdNull_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void readAssessment_hierarchyReadFails_returnsInternalServerError() {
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

    // ---------- readAssessment: existing data branches ----------

    @Test
    void readAssessment_existingData_notSubmittedWithinTime_redisCacheHit_returnsOk() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(detail));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.END_TIME, new Date(System.currentTimeMillis() + 100000));
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        Map<String, Object> cachedQuestionSet = new HashMap<>();
        cachedQuestionSet.put(Constants.IDENTIFIER, "assess1");
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(cachedQuestionSet));

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_existingData_notSubmittedWithinTime_cacheMiss_fallsBackToDbResponse() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(detail));

        Map<String, Object> dbQuestionSet = new HashMap<>();
        dbQuestionSet.put(Constants.IDENTIFIER, "assess1");
        String dbQuestionSetJson = new Gson().toJson(dbQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.END_TIME, new Date(System.currentTimeMillis() + 100000));
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE, dbQuestionSetJson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1")).thenReturn(null);

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_existingData_endTimeExpired_readsFreshAndUpdatesDb() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(detail));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.END_TIME, new Date(System.currentTimeMillis() - 100000));
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);
        when(assessmentRepository.addUserAssesmentDataToDB(
                org.mockito.ArgumentMatchers.eq("user1"), org.mockito.ArgumentMatchers.eq("assess1"),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                anyMap(), anyString())).thenReturn(true);

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    // ---------- readQuestionList: success paths ----------

    @Test
    void readQuestionList_cacheHitAndMiss_returnsQuestions() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1", "q2"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1")).thenReturn(null);

        Map<String, Object> dbUserAssessmentDetail = new HashMap<>();
        dbUserAssessmentDetail.put(Constants.IDENTIFIER, "assess1");
        dbUserAssessmentDetail.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        List<Map<String, Object>> sections = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        sections.add(section);
        dbUserAssessmentDetail.put(Constants.CHILDREN, sections);
        String dbJson = new Gson().toJson(dbUserAssessmentDetail);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE, dbJson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        Map<String, Object> cachedQuestion = new HashMap<>();
        cachedQuestion.put(Constants.IDENTIFIER, "q1");
        when(redisCacheMgr.mget(Arrays.asList("q1", "q2")))
                .thenReturn(Arrays.asList(realMapper.writeValueAsString(cachedQuestion), null));

        Map<String, Object> q2 = new HashMap<>();
        q2.put(Constants.IDENTIFIER, "q2");
        List<Map<String, Object>> q2List = new ArrayList<>();
        q2List.add(q2);
        Map<String, Object> q2Result = new HashMap<>();
        q2Result.put(Constants.QUESTIONS, q2List);
        Map<String, Object> q2QuestionMap = new HashMap<>();
        q2QuestionMap.put(Constants.RESULT, q2Result);
        List<Map<String, Object>> newQuestionList = new ArrayList<>();
        newQuestionList.add(q2QuestionMap);
        when(assessUtilServ.readQuestionDetails(Arrays.asList("q2"))).thenReturn(newQuestionList);

        when(assessUtilServ.filterQuestionMapDetail(anyMap(), anyString())).thenReturn(new HashMap<>());

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<Object> questions = (List<Object>) response.getResult().get(Constants.QUESTIONS);
        assertEquals(2, questions.size());
    }

    // ---------- submitAssessment: validateSubmitAssessmentRequest failure branches ----------

    @Test
    void submitAssessment_hierarchyEmpty_returnsReadAssessmentFailed() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1")).thenReturn("{}");

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.READ_ASSESSMENT_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessment_noExistingUserData_returnsUserAssessmentDataNotPresent() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.CHILDREN, new ArrayList<Map<String, Object>>());
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(new ArrayList<>());

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ASSESSMENT_DATA_NOT_PRESENT, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessment_alreadySubmitted_returnsAlreadySubmittedError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.CHILDREN, new ArrayList<Map<String, Object>>());

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.SUBMITTED);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_ALREADY_SUBMITTED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessment_submissionExpired_returnsExpiredError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        hierarchy.put(Constants.EXPECTED_DURATION, 10);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.CHILDREN, new ArrayList<Map<String, Object>>());

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date(System.currentTimeMillis() - 1000000));
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_SUBMIT_EXPIRED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessment_wrongSectionDetails_returnsWrongSectionError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> wrongSection = new HashMap<>();
        wrongSection.put(Constants.IDENTIFIER, "sectionX");
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(wrongSection);

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.WRONG_SECTION_DETAILS, response.getParams().getErrmsg());
    }

    // ---------- submitAssessment: success paths ----------

    private Map<String, Object> buildSubmitRequestWithSection(String assessmentId, String sectionId, List<String> answeredQuestionIds) {
        List<Map<String, Object>> submitQuestions = new ArrayList<>();
        for (String qId : answeredQuestionIds) {
            Map<String, Object> q = new HashMap<>();
            q.put(Constants.IDENTIFIER, qId);
            submitQuestions.add(q);
        }
        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, sectionId);
        submitSection.put(Constants.CHILDREN, submitQuestions);
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(submitSection);

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, assessmentId);
        submitRequest.put(Constants.COURSE_ID, "course1");
        submitRequest.put(Constants.BATCH_ID, "batch1");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);
        return submitRequest;
    }

    private Map<String, Object> buildNonPracticeHierarchySection(String sectionId) {
        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, sectionId);
        hierarchySection.put(Constants.OBJECT_TYPE, "Question");
        hierarchySection.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        return hierarchySection;
    }

    private Map<String, Object> buildQumlResult() {
        Map<String, Object> qumlResult = new HashMap<>();
        qumlResult.put(Constants.RESULT, 80.0);
        qumlResult.put(Constants.TOTAL, 1);
        qumlResult.put(Constants.BLANK, 0);
        qumlResult.put(Constants.CORRECT, 1);
        qumlResult.put(Constants.INCORRECT, 0);
        return qumlResult;
    }

    @Test
    void submitAssessment_practiceAssessmentLevel_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, Constants.PRACTICE_QUESTION_SET);
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(buildQumlResult());

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.OVERALL_RESULT));
        verify(kafkaProducer, never()).push(anyString(), any());
    }

    @Test
    void submitAssessment_practiceSectionLevel_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, Constants.PRACTICE_QUESTION_SET);
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.SECTION_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(buildQumlResult());

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.OVERALL_RESULT));
        verify(kafkaProducer, never()).push(anyString(), any());
    }

    @Test
    void submitAssessment_nonPracticeAssessmentLevel_writesDataAndTriggersKafka() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedSections.add(savedSection);
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJsonGson = new Gson().toJson(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJsonGson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        Map<String, Object> questionSetFromAssessment = new HashMap<>();
        questionSetFromAssessment.put(Constants.START_TIME, System.currentTimeMillis());
        questionSetFromAssessment.put(Constants.CHILDREN, savedSections);
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(questionSetFromAssessment));

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(buildQumlResult());

        when(assessmentRepository.updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any())).thenReturn(true);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(assessmentRepository).updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
        verify(kafkaProducer).push(anyString(), anyMap());
    }

    @Test
    void submitAssessment_nonPracticeSectionLevel_writesDataAndTriggersKafka() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.SECTION_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedSections.add(savedSection);
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJsonGson = new Gson().toJson(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJsonGson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        Map<String, Object> questionSetFromAssessment = new HashMap<>();
        questionSetFromAssessment.put(Constants.START_TIME, System.currentTimeMillis());
        questionSetFromAssessment.put(Constants.CHILDREN, savedSections);
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(questionSetFromAssessment));

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(buildQumlResult());

        when(assessmentRepository.updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any())).thenReturn(true);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(assessmentRepository).updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
        verify(kafkaProducer).push(anyString(), anyMap());
    }

    // ---------- additional coverage: readAssessment via live API response ----------

    @Test
    void readAssessment_notCached_fetchesFromApiAndStores() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1")).thenReturn(null);

        Map<String, Object> questionSetDetail = buildHierarchy("QUML Assessment");
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.QUESTION_SET, questionSetDetail);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        apiResponse.put(Constants.RESULT, result);
        when(assessUtilServ.getReadHierarchyApiResponse("assess1", "token1")).thenReturn(apiResponse);

        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(new ArrayList<>());
        when(assessmentRepository.addUserAssesmentDataToDB(
                org.mockito.ArgumentMatchers.eq("user1"), org.mockito.ArgumentMatchers.eq("assess1"),
                any(), any(), anyMap(), anyString())).thenReturn(true);

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    // ---------- additional coverage: readQuestionList branches ----------

    @Test
    void readQuestionList_userQuestionSetCacheHit_returnsQuestions() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> userAssessmentAllDetail = new HashMap<>();
        userAssessmentAllDetail.put(Constants.IDENTIFIER, "assess1");
        userAssessmentAllDetail.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        List<Map<String, Object>> sections = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("q1"));
        sections.add(section);
        userAssessmentAllDetail.put(Constants.CHILDREN, sections);
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(userAssessmentAllDetail));

        Map<String, Object> cachedQuestion = new HashMap<>();
        cachedQuestion.put(Constants.IDENTIFIER, "q1");
        when(redisCacheMgr.mget(Arrays.asList("q1")))
                .thenReturn(Arrays.asList(realMapper.writeValueAsString(cachedQuestion)));
        when(assessUtilServ.filterQuestionMapDetail(anyMap(), anyString())).thenReturn(new HashMap<>());

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<Object> questions = (List<Object>) response.getResult().get(Constants.QUESTIONS);
        assertEquals(1, questions.size());
    }

    @Test
    void readQuestionList_noExistingUserAssessmentData_returnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1")).thenReturn(null);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(new ArrayList<>());

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ASSESSMENT_DATA_NOT_PRESENT, response.getParams().getErrmsg());
    }

    // ---------- additional coverage: submitAssessment branches ----------

    @Test
    void submitAssessment_missingStartTime_returnsReadAssessmentStartTimeFailed() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.CHILDREN, new ArrayList<Map<String, Object>>());

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.READ_ASSESSMENT_START_TIME_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessment_blankAssessmentReadResponseKey_returnsQuestionReadFailed() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_SUBMIT_QUESTION_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessment_questionIdsMismatch_returnsInvalidQuestionError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q9"));
        savedSections.add(savedSection);
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJsonGson = new Gson().toJson(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJsonGson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_SUBMIT_INVALID_QUESTION, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessment_nonPracticeAssessmentLevel_redisCacheMiss_fallsBackToDbGson() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedSections.add(savedSection);
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJsonGson = new Gson().toJson(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJsonGson);
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE, savedQuestionSetJsonGson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1")).thenReturn(null);

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(buildQumlResult());

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.OVERALL_RESULT));
    }

    // ---------- additional branch-coverage tests: readAssessment ----------

    @Test
    void readAssessment_firstTimeRead_dbUpdateFails_setsErrorMessage() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(detail));
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1"))
                .thenReturn(new ArrayList<>());
        when(assessmentRepository.addUserAssesmentDataToDB(
                org.mockito.ArgumentMatchers.eq("user1"), org.mockito.ArgumentMatchers.eq("assess1"),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                anyMap(), anyString())).thenReturn(false);

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_DATA_START_TIME_NOT_UPDATED, response.getParams().getErrmsg());
    }

    @Test
    void readAssessment_existingData_submittedBeforeEndTime_readsFreshAndUpdatesDb() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(detail));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.SUBMITTED);
        recordMap.put(Constants.END_TIME, new Date(System.currentTimeMillis() + 100000));
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);
        when(assessmentRepository.addUserAssesmentDataToDB(
                org.mockito.ArgumentMatchers.eq("user1"), org.mockito.ArgumentMatchers.eq("assess1"),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                anyMap(), anyString())).thenReturn(true);

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_existingData_submittedBeforeEndTime_dbUpdateFails_setsErrorMessage() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(detail));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.SUBMITTED);
        recordMap.put(Constants.END_TIME, new Date(System.currentTimeMillis() + 100000));
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);
        when(assessmentRepository.addUserAssesmentDataToDB(
                org.mockito.ArgumentMatchers.eq("user1"), org.mockito.ArgumentMatchers.eq("assess1"),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                anyMap(), anyString())).thenReturn(false);

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_DATA_START_TIME_NOT_UPDATED, response.getParams().getErrmsg());
    }

    @Test
    void readAssessment_firstTimeRead_withSectionParams_mapsSectionLevelFieldsAndHandlesMissingMaxQuestions() throws Exception {
        when(serverProperties.getAssessmentSectionParams()).thenReturn(Arrays.asList("someParam"));
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> sectionWithParam = buildSection();
        sectionWithParam.put("someParam", "value1");
        Map<String, Object> sectionWithoutMaxQuestions = new HashMap<>();
        sectionWithoutMaxQuestions.put(Constants.IDENTIFIER, "section2");
        List<Map<String, Object>> questions2 = new ArrayList<>();
        Map<String, Object> q3 = new HashMap<>();
        q3.put(Constants.IDENTIFIER, "q3");
        questions2.add(q3);
        sectionWithoutMaxQuestions.put(Constants.CHILDREN, questions2);

        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.IDENTIFIER, "assess1");
        detail.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        detail.put(Constants.EXPECTED_DURATION, 300);
        detail.put(Constants.CHILDREN, Arrays.asList(sectionWithParam, sectionWithoutMaxQuestions));

        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(detail));
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1"))
                .thenReturn(new ArrayList<>());
        when(assessmentRepository.addUserAssesmentDataToDB(
                org.mockito.ArgumentMatchers.eq("user1"), org.mockito.ArgumentMatchers.eq("assess1"),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                anyMap(), anyString())).thenReturn(true);

        SBApiResponse response = service.readAssessment("assess1", "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    // ---------- additional branch-coverage tests: readQuestionList ----------

    @Test
    void readQuestionList_newQuestionListEmpty_returnsFailedToGetQuestionDetails() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1")).thenReturn(null);

        Map<String, Object> dbUserAssessmentDetail = new HashMap<>();
        dbUserAssessmentDetail.put(Constants.IDENTIFIER, "assess1");
        dbUserAssessmentDetail.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        List<Map<String, Object>> sections = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("q1"));
        sections.add(section);
        dbUserAssessmentDetail.put(Constants.CHILDREN, sections);
        String dbJson = new Gson().toJson(dbUserAssessmentDetail);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE, dbJson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        when(redisCacheMgr.mget(Arrays.asList("q1"))).thenReturn(Arrays.asList((String) null));
        when(assessUtilServ.readQuestionDetails(Arrays.asList("q1"))).thenReturn(new ArrayList<>());

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED_TO_GET_QUESTION_DETAILS, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_questionMapVariousShapes_skipsInvalidEntries() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1")).thenReturn(null);

        Map<String, Object> dbUserAssessmentDetail = new HashMap<>();
        dbUserAssessmentDetail.put(Constants.IDENTIFIER, "assess1");
        dbUserAssessmentDetail.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        List<Map<String, Object>> sections = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("q1"));
        sections.add(section);
        dbUserAssessmentDetail.put(Constants.CHILDREN, sections);
        String dbJson = new Gson().toJson(dbUserAssessmentDetail);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE, dbJson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        when(redisCacheMgr.mget(Arrays.asList("q1"))).thenReturn(Arrays.asList((String) null));

        Map<String, Object> questionMapMissingQuestions = new HashMap<>();
        questionMapMissingQuestions.put(Constants.RESULT, new HashMap<>());

        Map<String, Object> questionMapWithEmptyQuestion = new HashMap<>();
        Map<String, Object> resultWithEmptyQuestion = new HashMap<>();
        resultWithEmptyQuestion.put(Constants.QUESTIONS, Arrays.asList(new HashMap<>()));
        questionMapWithEmptyQuestion.put(Constants.RESULT, resultWithEmptyQuestion);

        List<Map<String, Object>> newQuestionList = new ArrayList<>();
        newQuestionList.add(questionMapMissingQuestions);
        newQuestionList.add(questionMapWithEmptyQuestion);
        when(assessUtilServ.readQuestionDetails(Arrays.asList("q1"))).thenReturn(newQuestionList);

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNull(response.getResult().get(Constants.QUESTIONS));
    }

    @Test
    void readQuestionList_requestMissingSearchKey_returnsIdentifierListEmpty() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> request = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_searchIdentifierListEmpty_returnsIdentifierListEmpty() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, new ArrayList<String>());
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_malformedRequestNotAMap_catchesExceptionReturnsIdentifierListEmpty() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        requestBody.put(Constants.REQUEST, "not-a-map");

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_hierarchyApiResponseFails_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1")).thenReturn(null);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "FAILED");
        apiResponse.put(Constants.RESULT, new HashMap<>());
        when(assessUtilServ.getReadHierarchyApiResponse("assess1", "token1")).thenReturn(apiResponse);

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_HIERARCHY_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_assessmentIdMismatch_returnsAssessmentIdInvalid() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> userAssessmentAllDetail = new HashMap<>();
        userAssessmentAllDetail.put(Constants.IDENTIFIER, "otherAssessId");
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(userAssessmentAllDetail));

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_ID_INVALID, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_questionIdsDontMatchAssessment_returnsBadRequestMismatch() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q3"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> userAssessmentAllDetail = new HashMap<>();
        userAssessmentAllDetail.put(Constants.IDENTIFIER, "assess1");
        userAssessmentAllDetail.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        List<Map<String, Object>> sections = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        sections.add(section);
        userAssessmentAllDetail.put(Constants.CHILDREN, sections);
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(userAssessmentAllDetail));

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.THE_QUESTIONS_IDS_PROVIDED_DONT_MATCH, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_practiceCategoryViaValidateQuestionListAPI_throwsNpeCaught() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        Map<String, Object> hierarchy = buildHierarchy(Constants.PRACTICE_QUESTION_SET);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1")).thenReturn(null);

        SBApiResponse response = service.readQuestionList(requestBody, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- additional branch-coverage tests: submitAssessment ----------

    @Test
    void submitAssessment_hierarchySectionNoMatchingSubmission_doesNotBreakInnerLoops() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection1 = buildNonPracticeHierarchySection("section1");
        Map<String, Object> hierarchySectionX = buildNonPracticeHierarchySection("sectionX");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection1);
        hierarchySections.add(hierarchySectionX);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        // submitted only "sectionX" -- so the first hierarchy section ("section1") finds no match
        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "sectionX", Arrays.asList("q1"));

        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1"));
        savedSections.add(savedSection);
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJsonGson = new Gson().toJson(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJsonGson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(savedQuestionSet));

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(buildQumlResult());

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.OVERALL_RESULT));
    }

    @Test
    void submitAssessment_dbReadResponseEmpty_breaksWithNullQuestionSetError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        Map<String, Object> validQuestionSetForIdCheck = new HashMap<>();
        List<Map<String, Object>> validSections = new ArrayList<>();
        Map<String, Object> validSection = new HashMap<>();
        validSection.put(Constants.CHILD_NODES, Arrays.asList("q1"));
        validSections.add(validSection);
        validQuestionSetForIdCheck.put(Constants.CHILDREN, validSections);
        String validJson = new Gson().toJson(validQuestionSetForIdCheck);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, validJson);
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE, "");
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1")).thenReturn(null);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Question Set From The Database returns Null", response.getParams().getErrmsg());
    }

    @Test
    void submitAssessment_hierarchyReadThrowsDuringValidate_returnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1")).thenReturn(null);
        when(assessUtilServ.getReadHierarchyApiResponse(anyString(), anyString()))
                .thenThrow(new RuntimeException("downstream failure"));

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_HIERARCHY_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessment_unknownScoreCutoffType_nonPractice_returnsOkWithEmptyResult() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, "unknownType");
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedSections.add(savedSection);
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJsonGson = new Gson().toJson(savedQuestionSet);
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(savedQuestionSet));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJsonGson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNull(response.getResult().get(Constants.OVERALL_RESULT));
        verify(kafkaProducer, never()).push(anyString(), any());
    }

    @Test
    void submitAssessment_competencyAssessment_withCompetenciesV3_addsCompetencyToKafkaResult() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "Competency Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));
        submitRequest.put("competencies_v3", "[{\"id\":\"c1\"}]");

        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedSections.add(savedSection);
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJsonGson = new Gson().toJson(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJsonGson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        Map<String, Object> questionSetFromAssessment = new HashMap<>();
        questionSetFromAssessment.put(Constants.START_TIME, System.currentTimeMillis());
        questionSetFromAssessment.put(Constants.CHILDREN, savedSections);
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(questionSetFromAssessment));

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(buildQumlResult());

        when(assessmentRepository.updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any())).thenReturn(true);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer).push(anyString(), anyMap());
    }

    @Test
    void submitAssessment_competencyAssessment_emptyCompetencyProps_setsEmptyString() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "Competency Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));
        submitRequest.put("competencies_v3", "[{}]");

        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedSections.add(savedSection);
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJsonGson = new Gson().toJson(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJsonGson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        Map<String, Object> questionSetFromAssessment = new HashMap<>();
        questionSetFromAssessment.put(Constants.START_TIME, System.currentTimeMillis());
        questionSetFromAssessment.put(Constants.CHILDREN, savedSections);
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(questionSetFromAssessment));

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(buildQumlResult());

        when(assessmentRepository.updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any())).thenReturn(true);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer).push(anyString(), anyMap());
    }

    @Test
    void submitAssessment_dbUpdateFails_skipsKafkaPush() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedSections.add(savedSection);
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJsonGson = new Gson().toJson(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJsonGson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        Map<String, Object> questionSetFromAssessment = new HashMap<>();
        questionSetFromAssessment.put(Constants.START_TIME, System.currentTimeMillis());
        questionSetFromAssessment.put(Constants.CHILDREN, savedSections);
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(questionSetFromAssessment));

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(buildQumlResult());

        when(assessmentRepository.updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any())).thenReturn(false);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer, never()).push(anyString(), any());
    }

    @Test
    void submitAssessment_withoutCourseAndBatchId_kafkaResultUsesEmptyDefaults() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        List<Map<String, Object>> submitQuestions = new ArrayList<>();
        Map<String, Object> submittedQuestion = new HashMap<>();
        submittedQuestion.put(Constants.IDENTIFIER, "q1");
        submitQuestions.add(submittedQuestion);
        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        submitSection.put(Constants.CHILDREN, submitQuestions);
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(submitSection);
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);

        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedSections.add(savedSection);
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJsonGson = new Gson().toJson(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.START_TIME, new Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJsonGson);
        existingData.add(recordMap);
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1")).thenReturn(existingData);

        Map<String, Object> questionSetFromAssessment = new HashMap<>();
        questionSetFromAssessment.put(Constants.START_TIME, System.currentTimeMillis());
        questionSetFromAssessment.put(Constants.CHILDREN, savedSections);
        when(redisCacheMgr.getCache(Constants.USER_ASSESS_REQ + "assess1" + "_" + "token1"))
                .thenReturn(realMapper.writeValueAsString(questionSetFromAssessment));

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(buildQumlResult());

        when(assessmentRepository.updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any())).thenReturn(true);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer).push(anyString(), anyMap());
    }

    @Test
    void submitAssessment_practiceSectionLevel_belowPassPercentage_notMarkedPass() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, Constants.PRACTICE_QUESTION_SET);
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.SECTION_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        Map<String, Object> lowScoreResult = new HashMap<>();
        lowScoreResult.put(Constants.RESULT, 20.0);
        lowScoreResult.put(Constants.TOTAL, 1);
        lowScoreResult.put(Constants.BLANK, 0);
        lowScoreResult.put(Constants.CORRECT, 0);
        lowScoreResult.put(Constants.INCORRECT, 1);

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(lowScoreResult);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertFalse((Boolean) response.getResult().get(Constants.PASS));
    }

    @Test
    void submitAssessment_practiceSectionLevel_calculateSectionResultsThrowsException_isCaught() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> hierarchySection = buildNonPracticeHierarchySection("section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, Constants.PRACTICE_QUESTION_SET);
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.SECTION_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_ID + "assess1"))
                .thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> submitRequest = buildSubmitRequestWithSection("assess1", "section1", Arrays.asList("q1"));

        Map<String, Object> incompleteResult = new HashMap<>();
        incompleteResult.put(Constants.RESULT, 80.0);
        // TOTAL intentionally omitted to trigger an NPE inside calculateSectionFinalResults, which is caught internally.

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(incompleteResult);

        SBApiResponse response = service.submitAssessment(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNull(response.getResult().get(Constants.OVERALL_RESULT));
    }

    // ---------- additional branch-coverage tests: retakeAssessment ----------

    @Test
    void retakeAssessment_exceptionThrown_returnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessmentRepository.fetchUserAssessmentDataFromDB("user1", "assess1"))
                .thenThrow(new RuntimeException("db failure"));

        SBApiResponse response = service.retakeAssessment("assess1", "token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }
}
