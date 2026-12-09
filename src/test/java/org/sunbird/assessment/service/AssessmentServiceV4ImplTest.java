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
    void setUp() {
        MockitoAnnotations.openMocks(this);
        realMapper = new ObjectMapper();
        service = new AssessmentServiceV4Impl(
                serverProperties,
                kafkaProducer,
                outboundRequestHandlerService,
                assessUtilServ,
                realMapper,
                assessmentRepository,
                accessTokenValidator,
                contentService);

        when(serverProperties.getAssessmentLevelParams()).thenReturn(Arrays.asList(
                Constants.IDENTIFIER, Constants.PRIMARY_CATEGORY, Constants.EXPECTED_DURATION));
        when(serverProperties.getAssessmentSectionParams()).thenReturn(new ArrayList<>());
        when(serverProperties.getUserAssessmentSubmissionDuration()).thenReturn("120");
        when(serverProperties.getPreEnrollmentAssessmentKey()).thenReturn("preEnrollmentCtx");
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

    // ---------- retakeAssessment: retake count verification branch ----------

    @Test
    void retakeAssessment_retakeVerificationEnabled_calculatesConsumedAttempts() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.MAX_ASSESSMENT_RETAKE_ATTEMPTS, 5);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(detail);
        when(serverProperties.isAssessmentRetakeCountVerificationEnabled()).thenReturn(true);

        List<Map<String, Object>> userAssessmentDataList = new ArrayList<>();
        Map<String, Object> rec1 = new HashMap<>();
        rec1.put(Constants.SUBMIT_ASSESSMENT_RESPONSE_KEY, "{}");
        userAssessmentDataList.add(rec1);
        Map<String, Object> rec2 = new HashMap<>();
        userAssessmentDataList.add(rec2);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(userAssessmentDataList);

        SBApiResponse response = service.retakeAssessment("assess1", "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(5, response.getResult().get(Constants.TOTAL_RETAKE_ATTEMPTS_ALLOWED));
        assertEquals(0, response.getResult().get(Constants.RETAKE_ATTEMPTS_CONSUMED));
    }

    // ---------- readAssessment: existing user data branches ----------

    @Test
    void readAssessment_existingData_notSubmittedWithinTime_returnsExistingQuestionSet() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.END_TIME, new java.util.Date(System.currentTimeMillis() + 100000));
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put("foo", "bar");
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(savedQuestionSet));
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        SBApiResponse response = service.readAssessment("assess1", "token1", false, null);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<?, ?> questionSet = (Map<?, ?>) response.getResult().get(Constants.QUESTION_SET);
        assertEquals("bar", questionSet.get("foo"));
    }

    @Test
    void readAssessment_existingData_submittedBeforeEndTime_reReadsFresh_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.SUBMITTED);
        recordMap.put(Constants.END_TIME, new java.util.Date(System.currentTimeMillis() + 100000));
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);
        when(assessUtilServ.validateContextLocking(anyMap(), any(), any(), anyString())).thenReturn("");
        when(assessmentRepository.addUserAssesmentDataToDB(anyString(), anyString(), any(), any(), anyMap(), anyString()))
                .thenReturn(true);

        SBApiResponse response = service.readAssessment("assess1", "token1", false, "ctx1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_existingData_contextLockingBlocks_returnsEarly() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.SUBMITTED);
        recordMap.put(Constants.END_TIME, new java.util.Date(System.currentTimeMillis() + 100000));
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);
        when(assessUtilServ.validateContextLocking(anyMap(), any(), any(), anyString())).thenReturn("locked");

        SBApiResponse response = service.readAssessment("assess1", "token1", false, "ctx1");

        assertNotNull(response);
        verify(assessmentRepository, never()).addUserAssesmentDataToDB(anyString(), anyString(), any(), any(), anyMap(), anyString());
    }

    // ---------- readQuestionList: additional branches ----------

    @Test
    void readQuestionList_identifierListEmpty_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");

        SBApiResponse response = service.readQuestionList(requestBody, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_nonPractice_fullSuccess() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));

        Map<String, Object> userQuestionSet = new HashMap<>();
        userQuestionSet.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        List<Map<String, Object>> sections = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        sections.add(section);
        userQuestionSet.put(Constants.CHILDREN, sections);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(userQuestionSet));
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.filterQuestionMapDetail(any(), any())).thenReturn(new HashMap<>());

        SBApiResponse response = service.readQuestionList(requestBody, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> questions = (List<?>) response.getResult().get(Constants.QUESTIONS);
        assertEquals(1, questions.size());
    }

    // ---------- submitAssessmentAsync: additional branches ----------

    @Test
    void submitAssessmentAsync_languageMismatch_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.LANGUAGE, "hi");
        submitRequest.put(Constants.CHILDREN, new ArrayList<Map<String, Object>>());

        Map<String, Object> hierarchy = buildHierarchy(Constants.PRACTICE_QUESTION_SET);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void submitAssessmentAsync_hierarchyReadFailed_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.READ_ASSESSMENT_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_practiceAssessmentLevel_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> submitQuestions = new ArrayList<>();
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        submitQuestions.add(q1);
        submitSection.put(Constants.CHILDREN, submitQuestions);
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(submitSection);

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.COURSE_ID, "course1");
        submitRequest.put(Constants.LANGUAGE, "en");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.OBJECT_TYPE, "Question");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, Constants.PRACTICE_QUESTION_SET);
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1Mapped");
        when(contentService.readContent(anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        Map<String, Object> qumlResult = new HashMap<>();
        qumlResult.put(Constants.RESULT, 80.0);
        qumlResult.put(Constants.TOTAL, 1);
        qumlResult.put(Constants.BLANK, 0);
        qumlResult.put(Constants.CORRECT, 1);
        qumlResult.put(Constants.INCORRECT, 0);
        qumlResult.put(Constants.CHILDREN, new ArrayList<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(qumlResult);

        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any()))
                .thenReturn(Constants.SUCCESS);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.PRACTICE_QUESTION_SET, response.getResult().get(Constants.PRIMARY_CATEGORY));
        verify(contentService).updateContentProgress(anyString(), anyMap(), anyString(), any());
        verify(kafkaProducer, never()).push(anyString(), any());
    }

    @Test
    void submitAssessmentAsync_practiceSectionLevel_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> submitQuestions = new ArrayList<>();
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        submitQuestions.add(q1);
        submitSection.put(Constants.CHILDREN, submitQuestions);
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(submitSection);

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.COURSE_ID, "course1");
        submitRequest.put(Constants.LANGUAGE, "en");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.OBJECT_TYPE, "Question");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, Constants.PRACTICE_QUESTION_SET);
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.SECTION_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1Mapped");
        when(contentService.readContent(anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        Map<String, Object> qumlResult = new HashMap<>();
        qumlResult.put(Constants.RESULT, 80.0);
        qumlResult.put(Constants.TOTAL, 1);
        qumlResult.put(Constants.BLANK, 0);
        qumlResult.put(Constants.CORRECT, 1);
        qumlResult.put(Constants.INCORRECT, 0);
        qumlResult.put(Constants.CHILDREN, new ArrayList<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(qumlResult);

        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any()))
                .thenReturn(Constants.SUCCESS);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.PRACTICE_QUESTION_SET, response.getResult().get(Constants.PRIMARY_CATEGORY));
        verify(contentService).updateContentProgress(anyString(), anyMap(), anyString(), any());
    }

    @Test
    void submitAssessmentAsync_nonPracticeAssessmentLevel_writesDataAndTriggersKafka() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> submitQuestions = new ArrayList<>();
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        submitQuestions.add(q1);
        submitSection.put(Constants.CHILDREN, submitQuestions);
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(submitSection);

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.COURSE_ID, "course1");
        submitRequest.put(Constants.BATCH_ID, "batch1");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.OBJECT_TYPE, "Question");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, hierarchySections);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);

        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.START_TIME, System.currentTimeMillis());
        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedSections.add(savedSection);
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJson = realMapper.writeValueAsString(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.START_TIME, new java.util.Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJson);
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1Mapped");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        Map<String, Object> qumlResult = new HashMap<>();
        qumlResult.put(Constants.RESULT, 80.0);
        qumlResult.put(Constants.TOTAL, 1);
        qumlResult.put(Constants.BLANK, 0);
        qumlResult.put(Constants.CORRECT, 1);
        qumlResult.put(Constants.INCORRECT, 0);
        qumlResult.put(Constants.CHILDREN, new ArrayList<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(qumlResult);

        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any()))
                .thenReturn(Constants.SUCCESS);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(assessmentRepository).updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
        verify(kafkaProducer).push(any(), any());
    }

    // ---------- handleAssessmentSubmitRequest: additional branches ----------

    @Test
    void handleAssessmentSubmitRequest_alreadySubmitted_returnsEarly() {
        Map<String, Object> asyncRequest = new HashMap<>();
        asyncRequest.put(Constants.USER_ID_CONSTANT, "user1");
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.CHILDREN, new ArrayList<Map<String, Object>>());
        asyncRequest.put(Constants.REQUEST, submitRequest);

        Map<String, Object> hierarchy = buildHierarchy("QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), any()))
                .thenReturn(hierarchy);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.SUBMITTED);
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        service.handleAssessmentSubmitRequest(asyncRequest, false, "token1");

        verify(assessmentRepository, never()).updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
    }

    @Test
    void handleAssessmentSubmitRequest_practiceCategory_skipsSectionProcessing() {
        Map<String, Object> asyncRequest = new HashMap<>();
        asyncRequest.put(Constants.USER_ID_CONSTANT, "user1");

        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(submitSection);

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);
        asyncRequest.put(Constants.REQUEST, submitRequest);

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.PRIMARY_CATEGORY, Constants.PRACTICE_QUESTION_SET);
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), any()))
                .thenReturn(hierarchy);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        service.handleAssessmentSubmitRequest(asyncRequest, false, "token1");

        verify(assessUtilServ, never()).validateQumlAssessment(anyList(), anyList(), anyMap());
    }

    @Test
    void handleAssessmentSubmitRequest_nonPracticeAssessmentLevel_writesDataAndTriggersKafka() throws Exception {
        Map<String, Object> asyncRequest = new HashMap<>();
        asyncRequest.put(Constants.USER_ID_CONSTANT, "user1");

        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> submitQuestions = new ArrayList<>();
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        submitQuestions.add(q1);
        submitSection.put(Constants.CHILDREN, submitQuestions);
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(submitSection);

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);
        asyncRequest.put(Constants.REQUEST, submitRequest);

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), any()))
                .thenReturn(hierarchy);

        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.START_TIME, System.currentTimeMillis());
        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedSections.add(savedSection);
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJson = realMapper.writeValueAsString(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJson);
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), any()))
                .thenReturn(new HashMap<>());

        Map<String, Object> qumlResult = new HashMap<>();
        qumlResult.put(Constants.RESULT, 80.0);
        qumlResult.put(Constants.TOTAL, 1);
        qumlResult.put(Constants.BLANK, 0);
        qumlResult.put(Constants.CORRECT, 1);
        qumlResult.put(Constants.INCORRECT, 0);
        qumlResult.put(Constants.CHILDREN, new ArrayList<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(qumlResult);

        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        service.handleAssessmentSubmitRequest(asyncRequest, false, "token1");

        verify(assessmentRepository).updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
        verify(kafkaProducer).push(any(), any());
    }

    @Test
    void handleAssessmentSubmitRequest_nonPracticeSectionLevel_writesDataAndTriggersKafka() throws Exception {
        Map<String, Object> asyncRequest = new HashMap<>();
        asyncRequest.put(Constants.USER_ID_CONSTANT, "user1");

        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> submitQuestions = new ArrayList<>();
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        submitQuestions.add(q1);
        submitSection.put(Constants.CHILDREN, submitQuestions);
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(submitSection);

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);
        asyncRequest.put(Constants.REQUEST, submitRequest);

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.SECTION_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), any()))
                .thenReturn(hierarchy);

        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.START_TIME, System.currentTimeMillis());
        List<Map<String, Object>> savedSections = new ArrayList<>();
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedSections.add(savedSection);
        savedQuestionSet.put(Constants.CHILDREN, savedSections);
        String savedQuestionSetJson = realMapper.writeValueAsString(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJson);
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), any()))
                .thenReturn(new HashMap<>());

        Map<String, Object> qumlResult = new HashMap<>();
        qumlResult.put(Constants.RESULT, 80.0);
        qumlResult.put(Constants.TOTAL, 1);
        qumlResult.put(Constants.BLANK, 0);
        qumlResult.put(Constants.CORRECT, 1);
        qumlResult.put(Constants.INCORRECT, 0);
        qumlResult.put(Constants.CHILDREN, new ArrayList<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(qumlResult);

        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        service.handleAssessmentSubmitRequest(asyncRequest, false, "token1");

        verify(assessmentRepository).updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
        verify(kafkaProducer).push(any(), any());
    }

    // ---------- submitAssessmentAsync: validateSubmitAssessmentRequest branches ----------

    private Map<String, Object> buildNonPracticeSubmitRequest() {
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        submitSection.put(Constants.CHILDREN, Arrays.asList(q1));
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.COURSE_ID, "course1");
        submitRequest.put(Constants.CHILDREN, Arrays.asList(submitSection));
        return submitRequest;
    }

    private Map<String, Object> buildNonPracticeHierarchy(String scoreCutOffType) {
        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.OBJECT_TYPE, "Question");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, scoreCutOffType);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, Arrays.asList(hierarchySection));
        return hierarchy;
    }

    @Test
    void submitAssessmentAsync_userAssessmentDataNotPresent_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> submitRequest = buildNonPracticeSubmitRequest();
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildNonPracticeHierarchy(Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ASSESSMENT_DATA_NOT_PRESENT, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_startTimeMissing_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> submitRequest = buildNonPracticeSubmitRequest();
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildNonPracticeHierarchy(Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF));

        List<Map<String, Object>> existingData = new ArrayList<>();
        existingData.add(new HashMap<>());
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.READ_ASSESSMENT_START_TIME_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_submissionExpired_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> submitRequest = buildNonPracticeSubmitRequest();
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildNonPracticeHierarchy(Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.START_TIME, new java.util.Date(System.currentTimeMillis() - 100000000L));
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_SUBMIT_EXPIRED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_wrongSectionDetails_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> submitRequest = buildNonPracticeSubmitRequest();

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "otherSection");
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, Arrays.asList(hierarchySection));
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.START_TIME, new java.util.Date());
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.WRONG_SECTION_DETAILS, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_questionSetReadFailed_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> submitRequest = buildNonPracticeSubmitRequest();
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildNonPracticeHierarchy(Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.START_TIME, new java.util.Date());
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_SUBMIT_QUESTION_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_invalidQuestionIds_returnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> submitRequest = buildNonPracticeSubmitRequest();
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildNonPracticeHierarchy(Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF));

        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("qOther"));
        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.CHILDREN, Arrays.asList(savedSection));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.START_TIME, new java.util.Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(savedQuestionSet));
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_SUBMIT_INVALID_QUESTION, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_nonPracticeSectionLevel_writesDataAndTriggersKafka() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> submitRequest = buildNonPracticeSubmitRequest();
        submitRequest.put(Constants.BATCH_ID, "batch1");

        Map<String, Object> hierarchy = buildNonPracticeHierarchy(Constants.SECTION_LEVEL_SCORE_CUTOFF);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);

        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.START_TIME, System.currentTimeMillis());
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedQuestionSet.put(Constants.CHILDREN, Arrays.asList(savedSection));
        String savedQuestionSetJson = realMapper.writeValueAsString(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.START_TIME, new java.util.Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJson);
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1Mapped");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        Map<String, Object> qumlResult = new HashMap<>();
        qumlResult.put(Constants.RESULT, 80.0);
        qumlResult.put(Constants.TOTAL, 1);
        qumlResult.put(Constants.BLANK, 0);
        qumlResult.put(Constants.CORRECT, 1);
        qumlResult.put(Constants.INCORRECT, 0);
        qumlResult.put(Constants.CHILDREN, new ArrayList<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(qumlResult);

        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any()))
                .thenReturn(Constants.SUCCESS);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(assessmentRepository).updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
        verify(kafkaProducer).push(any(), any());
    }

    @Test
    void submitAssessmentAsync_competencyAssessment_mapsCompetencyDataAndPushesKafka() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> submitRequest = buildNonPracticeSubmitRequest();
        submitRequest.put(Constants.BATCH_ID, "batch1");
        submitRequest.put("competencies_v3", "[{\"id\":\"comp1\"}]");

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.OBJECT_TYPE, "Question");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "Competency Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, Arrays.asList(hierarchySection));
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);

        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.START_TIME, System.currentTimeMillis());
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedQuestionSet.put(Constants.CHILDREN, Arrays.asList(savedSection));
        String savedQuestionSetJson = realMapper.writeValueAsString(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.START_TIME, new java.util.Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJson);
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1Mapped");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        Map<String, Object> qumlResult = new HashMap<>();
        qumlResult.put(Constants.RESULT, 80.0);
        qumlResult.put(Constants.TOTAL, 1);
        qumlResult.put(Constants.BLANK, 0);
        qumlResult.put(Constants.CORRECT, 1);
        qumlResult.put(Constants.INCORRECT, 0);
        qumlResult.put(Constants.CHILDREN, new ArrayList<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(qumlResult);

        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer).push(any(), any());
    }

    // ---------- readAssessment: additional branches ----------

    @Test
    void readAssessment_firstTimeRead_missingExpectedDuration_returnsAssessmentInvalid() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.readAssessment("assess1", "token1", false, null);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_INVALID, response.getParams().getErrmsg());
    }

    @Test
    void readAssessment_firstTimeRead_dbUpdateFails_returnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(new ArrayList<>());
        when(assessUtilServ.validateContextLocking(anyMap(), any(), any(), anyString())).thenReturn("");
        when(assessmentRepository.addUserAssesmentDataToDB(anyString(), anyString(), any(), any(), anyMap(), anyString()))
                .thenReturn(false);

        SBApiResponse response = service.readAssessment("assess1", "token1", false, null);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_DATA_START_TIME_NOT_UPDATED, response.getParams().getErrmsg());
    }

    @Test
    void readAssessment_existingData_endTimeExpired_reReadsFresh_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordMap.put(Constants.END_TIME, new java.util.Date(System.currentTimeMillis() - 100000));
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);
        when(assessUtilServ.validateContextLocking(anyMap(), any(), any(), anyString())).thenReturn("");
        when(assessmentRepository.addUserAssesmentDataToDB(anyString(), anyString(), any(), any(), anyMap(), anyString()))
                .thenReturn(true);

        SBApiResponse response = service.readAssessment("assess1", "token1", false, "ctx1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    // ---------- readQuestionList: validateQuestionListAPI additional branches ----------

    @Test
    void readQuestionList_hierarchyReadFailed_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.readQuestionList(requestBody, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_HIERARCHY_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_existingDataEmpty_returnsUserAssessmentDataNotPresent() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.readQuestionList(requestBody, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ASSESSMENT_DATA_NOT_PRESENT, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_questionIdsDontMatch_returnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("qX"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));

        Map<String, Object> userQuestionSet = new HashMap<>();
        userQuestionSet.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        userQuestionSet.put(Constants.CHILDREN, Arrays.asList(section));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(userQuestionSet));
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        SBApiResponse response = service.readQuestionList(requestBody, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.THE_QUESTIONS_IDS_PROVIDED_DONT_MATCH, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_userAssessmentAllDetailEmptyAfterParse_returnsAssessmentIdInvalid() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, Arrays.asList("q1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, "{}");
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        SBApiResponse response = service.readQuestionList(requestBody, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_ID_INVALID, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_requestValueNotAMap_returnsIdentifierListEmptyBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        requestBody.put(Constants.REQUEST, "notAMap");

        SBApiResponse response = service.readQuestionList(requestBody, "token1", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    // ---------- readWheebox: empty result branch ----------

    @Test
    void readWheebox_emptyResult_doesNotAddResponse() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.fetchWheebox("user1")).thenReturn(new HashMap<>());

        SBApiResponse response = service.readWheebox("token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNull(response.getResult().get(Constants.RESPONSE));
    }

    // ---------- submitAssessmentAsync: createResponseMapWithProperStructure empty-result branch ----------

    @Test
    void submitAssessmentAsync_emptyQumlResult_usesDefaultZeroScoreStructure() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> submitQuestions = new ArrayList<>();
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        submitQuestions.add(q1);
        submitSection.put(Constants.CHILDREN, submitQuestions);
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(submitSection);

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.COURSE_ID, "course1");
        submitRequest.put(Constants.LANGUAGE, "en");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.OBJECT_TYPE, "Question");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        hierarchySection.put(Constants.CHILDREN, Arrays.asList("q1"));
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, Constants.PRACTICE_QUESTION_SET);
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1Mapped");
        when(contentService.readContent(anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(new HashMap<>());
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any()))
                .thenReturn(Constants.SUCCESS);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(false, response.getResult().get(Constants.PASS));
        assertEquals(0.0, response.getResult().get(Constants.OVERALL_RESULT));
    }

    // ---------- retakeAssessment: exception and null-value branches ----------

    @Test
    void retakeAssessment_exceptionThrown_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenThrow(new RuntimeException("cache down"));

        SBApiResponse response = service.retakeAssessment("assess1", "token1", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void retakeAssessment_retakeVerificationEnabled_nullResponseValueRecordNotCounted() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.MAX_ASSESSMENT_RETAKE_ATTEMPTS, 3);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(detail);
        when(serverProperties.isAssessmentRetakeCountVerificationEnabled()).thenReturn(true);

        List<Map<String, Object>> userAssessmentDataList = new ArrayList<>();
        Map<String, Object> recWithNullValue = new HashMap<>();
        recWithNullValue.put(Constants.SUBMIT_ASSESSMENT_RESPONSE_KEY, null);
        userAssessmentDataList.add(recWithNullValue);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(userAssessmentDataList);

        SBApiResponse response = service.retakeAssessment("assess1", "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(3, response.getResult().get(Constants.TOTAL_RETAKE_ATTEMPTS_ALLOWED));
        assertEquals(-1, response.getResult().get(Constants.RETAKE_ATTEMPTS_CONSUMED));
    }

    // ---------- readAssessment: first-time-read context-locking branch ----------

    @Test
    void readAssessment_firstTimeRead_contextLockingBlocks_returnsEarly() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("QUML Assessment"));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(new ArrayList<>());
        when(assessUtilServ.validateContextLocking(anyMap(), any(), any(), anyString())).thenReturn("locked");

        SBApiResponse response = service.readAssessment("assess1", "token1", false, "ctx1");

        assertNotNull(response);
        verify(assessmentRepository, never())
                .addUserAssesmentDataToDB(anyString(), anyString(), any(), any(), anyMap(), anyString());
    }

    // ---------- readAssessmentResultV4: additional branches ----------

    @Test
    void readAssessmentResultV4_latestResponseBlank_doesNotPopulateResponse() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        requestBody.put(Constants.BATCH_ID, "batch1");
        requestBody.put(Constants.COURSE_ID, "course1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestBody);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.SUBMITTED);
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        SBApiResponse response = service.readAssessmentResultV4(request, "token1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNull(response.getResult().get(Constants.STATUS_IS_IN_PROGRESS));
    }

    @Test
    void readAssessmentResultV4_mapperThrowsException_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        requestBody.put(Constants.BATCH_ID, "batch1");
        requestBody.put(Constants.COURSE_ID, "course1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestBody);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.SUBMITTED);
        recordMap.put(Constants.SUBMIT_ASSESSMENT_RESPONSE_KEY, "{invalid-json");
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        SBApiResponse response = service.readAssessmentResultV4(request, "token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readAssessmentResultV4_requestBodyEmpty_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.readAssessmentResultV4(request, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_REQUEST, response.getParams().getErrmsg());
    }

    @Test
    void readAssessmentResultV4_missingCourseId_returnsBadRequestWithMandatoryFieldsMessage() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        requestBody.put(Constants.BATCH_ID, "batch1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestBody);

        SBApiResponse response = service.readAssessmentResultV4(request, "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains(Constants.COURSE_ID));
    }

    // ---------- submitAssessmentAsync: editMode + exception + competency edge branches ----------

    @Test
    void submitAssessmentAsync_editModeNonPractice_skipsWritingAndReturnsOk() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> submitQuestions = new ArrayList<>();
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        submitQuestions.add(q1);
        submitSection.put(Constants.CHILDREN, submitQuestions);
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(submitSection);

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.COURSE_ID, "course1");
        submitRequest.put(Constants.LANGUAGE, "en");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.OBJECT_TYPE, "Question");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1Mapped");
        when(contentService.readContent(anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        Map<String, Object> qumlResult = new HashMap<>();
        qumlResult.put(Constants.RESULT, 80.0);
        qumlResult.put(Constants.TOTAL, 1);
        qumlResult.put(Constants.BLANK, 0);
        qumlResult.put(Constants.CORRECT, 1);
        qumlResult.put(Constants.INCORRECT, 0);
        qumlResult.put(Constants.CHILDREN, new ArrayList<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(qumlResult);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", true);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(contentService, never()).updateContentProgress(anyString(), anyMap(), anyString(), any());
        verify(kafkaProducer, never()).push(anyString(), any());
    }

    @Test
    void submitAssessmentAsync_exceptionThrown_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenThrow(new RuntimeException("cache down"));

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void submitAssessmentAsync_competencyArrayEmpty_exceptionCaughtInWriteData() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> submitRequest = buildNonPracticeSubmitRequest();
        submitRequest.put(Constants.BATCH_ID, "batch1");
        submitRequest.put("competencies_v3", "[]");

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.OBJECT_TYPE, "Question");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "Competency Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, Arrays.asList(hierarchySection));
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);

        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.START_TIME, System.currentTimeMillis());
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedQuestionSet.put(Constants.CHILDREN, Arrays.asList(savedSection));
        String savedQuestionSetJson = realMapper.writeValueAsString(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.START_TIME, new java.util.Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJson);
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1Mapped");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        Map<String, Object> qumlResult = new HashMap<>();
        qumlResult.put(Constants.RESULT, 80.0);
        qumlResult.put(Constants.TOTAL, 1);
        qumlResult.put(Constants.BLANK, 0);
        qumlResult.put(Constants.CORRECT, 1);
        qumlResult.put(Constants.INCORRECT, 0);
        qumlResult.put(Constants.CHILDREN, new ArrayList<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(qumlResult);

        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer, never()).push(any(), any());
    }

    @Test
    void submitAssessmentAsync_competencyPropsEmpty_putsEmptyStringAndPushesKafka() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> submitRequest = buildNonPracticeSubmitRequest();
        submitRequest.put(Constants.BATCH_ID, "batch1");
        submitRequest.put("competencies_v3", "[{}]");

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        hierarchySection.put(Constants.OBJECT_TYPE, "Question");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        hierarchy.put(Constants.PRIMARY_CATEGORY, "Competency Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.EXPECTED_DURATION, 300);
        hierarchy.put(Constants.CHILDREN, Arrays.asList(hierarchySection));
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);

        Map<String, Object> savedQuestionSet = new HashMap<>();
        savedQuestionSet.put(Constants.START_TIME, System.currentTimeMillis());
        Map<String, Object> savedSection = new HashMap<>();
        savedSection.put(Constants.IDENTIFIER, "section1");
        savedSection.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        savedQuestionSet.put(Constants.CHILDREN, Arrays.asList(savedSection));
        String savedQuestionSetJson = realMapper.writeValueAsString(savedQuestionSet);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.START_TIME, new java.util.Date());
        recordMap.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, savedQuestionSetJson);
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1Mapped");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        Map<String, Object> qumlResult = new HashMap<>();
        qumlResult.put(Constants.RESULT, 80.0);
        qumlResult.put(Constants.TOTAL, 1);
        qumlResult.put(Constants.BLANK, 0);
        qumlResult.put(Constants.CORRECT, 1);
        qumlResult.put(Constants.INCORRECT, 0);
        qumlResult.put(Constants.CHILDREN, new ArrayList<>());
        when(assessUtilServ.validateQumlAssessment(anyList(), anyList(), anyMap())).thenReturn(qumlResult);

        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token1", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer).push(any(), any());
    }

    // ---------- handleAssessmentSubmitRequest: null-question-set and exception branches ----------

    @Test
    void handleAssessmentSubmitRequest_questionSetNull_breaksWithError() {
        Map<String, Object> asyncRequest = new HashMap<>();
        asyncRequest.put(Constants.USER_ID_CONSTANT, "user1");

        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> sectionListFromSubmitRequest = new ArrayList<>();
        sectionListFromSubmitRequest.add(submitSection);

        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.CHILDREN, sectionListFromSubmitRequest);
        asyncRequest.put(Constants.REQUEST, submitRequest);

        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> hierarchySections = new ArrayList<>();
        hierarchySections.add(hierarchySection);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.PRIMARY_CATEGORY, "QUML Assessment");
        hierarchy.put(Constants.SCORE_CUTOFF_TYPE, Constants.ASSESSMENT_LEVEL_SCORE_CUTOFF);
        hierarchy.put(Constants.CHILDREN, hierarchySections);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), any()))
                .thenReturn(hierarchy);

        List<Map<String, Object>> existingData = new ArrayList<>();
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        existingData.add(recordMap);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingData);

        service.handleAssessmentSubmitRequest(asyncRequest, false, "token1");

        verify(assessUtilServ, never()).validateQumlAssessment(anyList(), anyList(), anyMap());
        verify(assessmentRepository, never()).updateUserAssesmentDataToDB(
                anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
    }

    @Test
    void handleAssessmentSubmitRequest_exceptionThrown_doesNotThrow() {
        Map<String, Object> asyncRequest = new HashMap<>();
        asyncRequest.put(Constants.USER_ID_CONSTANT, "user1");
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        asyncRequest.put(Constants.REQUEST, submitRequest);

        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), any()))
                .thenThrow(new RuntimeException("cache down"));

        service.handleAssessmentSubmitRequest(asyncRequest, false, "token1");

        verify(assessUtilServ, never()).readUserSubmittedAssessmentRecords(anyString(), anyString());
    }
}
