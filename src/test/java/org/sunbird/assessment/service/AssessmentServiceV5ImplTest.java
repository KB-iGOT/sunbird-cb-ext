package org.sunbird.assessment.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.assessment.repo.AssessmentRepository;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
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
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AssessmentServiceV5ImplTest {

    @Mock private CbExtServerProperties serverProperties;
    @Mock private Producer kafkaProducer;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private AssessmentUtilServiceV2 assessUtilServ;
    @Mock private AssessmentRepository assessmentRepository;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private ContentService contentService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private Producer producer;

    private AssessmentServiceV5Impl service;
    private ObjectMapper realMapper;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        realMapper = new ObjectMapper();
        service = new AssessmentServiceV5Impl(serverProperties, kafkaProducer, outboundRequestHandlerService,
                assessUtilServ, realMapper, assessmentRepository, accessTokenValidator, contentService,
                cassandraOperation, producer);

        when(serverProperties.getAssessmentLevelParams()).thenReturn(Arrays.asList(
                Constants.IDENTIFIER, Constants.PRIMARY_CATEGORY, Constants.ASSESSMENT_TYPE,
                Constants.EXPECTED_DURATION, Constants.MAX_ASSESSMENT_RETAKE_ATTEMPTS, Constants.CONTEXT_CATEGORY_TAG));
        when(serverProperties.getAssessmentSectionParams()).thenReturn(Arrays.asList(
                Constants.IDENTIFIER, Constants.NAME, Constants.MINIMUM_PASS_PERCENTAGE,
                Constants.TOTAL_MARKS, Constants.MAX_QUESTIONS));
        when(serverProperties.getUserAssessmentSubmissionDuration()).thenReturn("300");
        when(serverProperties.getPreEnrollmentAssessmentKey()).thenReturn("preEnrollmentCtx");
        when(serverProperties.getAssessmentSubmitTopic()).thenReturn("assessment-submit-topic");
        when(serverProperties.getCqfAssessmentPostPublishTopic()).thenReturn("post-publish-topic");
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getUpdateOrgPath()).thenReturn("/update/org");
        when(serverProperties.getQuestionSetPublish()).thenReturn("/publish");
        when(serverProperties.getAssessmentHost()).thenReturn("http://assessment-host");
    }

    // ---------- builders ----------

    private Map<String, Object> buildSection(String assessmentType) {
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.IDENTIFIER, "section1");
        section.put(Constants.NAME, "Section 1");
        section.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        section.put(Constants.TOTAL_MARKS, 10);

        List<Map<String, Object>> questions = new ArrayList<>();
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        q1.put(Constants.QUESTION_LEVEL, "EASY");
        Map<String, Object> q2 = new HashMap<>();
        q2.put(Constants.IDENTIFIER, "q2");
        q2.put(Constants.QUESTION_LEVEL, "EASY");
        questions.add(q1);
        questions.add(q2);
        section.put(Constants.CHILDREN, questions);

        if (Constants.QUESTION_WEIGHTAGE.equalsIgnoreCase(assessmentType)) {
            Map<String, Map<String, Object>> sectionLevelDef = new HashMap<>();
            Map<String, Object> easyDef = new HashMap<>();
            easyDef.put(Constants.NO_OF_QUESTIONS, 1);
            easyDef.put("marksForQuestion", 2);
            sectionLevelDef.put("EASY", easyDef);
            section.put(Constants.SECTION_LEVEL_DEFINITION, sectionLevelDef);
        } else {
            section.put(Constants.MAX_QUESTIONS, 2);
        }
        return section;
    }

    private Map<String, Object> buildHierarchy(String assessmentType, String primaryCategory, Integer expectedDuration,
                                                Integer maxRetake, String contextCategory) {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.IDENTIFIER, "assess1");
        detail.put(Constants.PRIMARY_CATEGORY, primaryCategory);
        detail.put(Constants.ASSESSMENT_TYPE, assessmentType);
        if (expectedDuration != null) {
            detail.put(Constants.EXPECTED_DURATION, expectedDuration);
        }
        if (maxRetake != null) {
            detail.put(Constants.MAX_ASSESSMENT_RETAKE_ATTEMPTS, maxRetake);
        }
        if (contextCategory != null) {
            detail.put(Constants.CONTEXT_CATEGORY_TAG, contextCategory);
        }
        List<Map<String, Object>> sections = new ArrayList<>();
        sections.add(buildSection(assessmentType));
        detail.put(Constants.CHILDREN, sections);
        return detail;
    }

    private Map<String, Object> buildResultMap(double result, int blank, int correct, int incorrect) {
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.RESULT, result);
        resultMap.put(Constants.BLANK, blank);
        resultMap.put(Constants.CORRECT, correct);
        resultMap.put(Constants.INCORRECT, incorrect);
        resultMap.put(Constants.CHILDREN, Collections.emptyList());
        resultMap.put(Constants.SECTION_RESULT, Collections.emptyMap());
        resultMap.put(Constants.TOTAL_MARKS, 10);
        resultMap.put(Constants.SECTION_MARKS, 8.0);
        return resultMap;
    }

    // ---------- retakeAssessment ----------

    @Test
    void retakeAssessment_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.retakeAssessment("assess1", "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void retakeAssessment_emptyHierarchyReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.retakeAssessment("assess1", "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_HIERARCHY_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void retakeAssessment_preEnrollmentContextReturnsOneAttempt() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, null, "preEnrollmentCtx"));

        SBApiResponse response = service.retakeAssessment("assess1", "token", false);

        assertEquals(1, response.getResult().get(Constants.TOTAL_RETAKE_ATTEMPTS_ALLOWED));
        assertEquals(0, response.getResult().get(Constants.RETAKE_ATTEMPTS_CONSUMED));
    }

    @Test
    void retakeAssessment_normalContextCalculatesConsumedAttempts() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> submittedRecords = new ArrayList<>();
        Map<String, Object> record1 = new HashMap<>();
        record1.put(Constants.SUBMIT_ASSESSMENT_RESPONSE_KEY, "{}");
        Map<String, Object> record2 = new HashMap<>();
        record2.put(Constants.SUBMIT_ASSESSMENT_RESPONSE_KEY, "{}");
        submittedRecords.add(record1);
        submittedRecords.add(record2);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(submittedRecords);

        SBApiResponse response = service.retakeAssessment("assess1", "token", false);

        assertEquals(3, response.getResult().get(Constants.TOTAL_RETAKE_ATTEMPTS_ALLOWED));
        assertEquals(1, response.getResult().get(Constants.RETAKE_ATTEMPTS_CONSUMED));
    }

    @Test
    void retakeAssessment_exceptionReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.retakeAssessment("assess1", "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void retakeAssessment_nonPreEnrollmentContextCategoryCalculatesConsumedAttempts() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, "someOtherContext"));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.retakeAssessment("assess1", "token", false);

        assertEquals(3, response.getResult().get(Constants.TOTAL_RETAKE_ATTEMPTS_ALLOWED));
        assertEquals(-1, response.getResult().get(Constants.RETAKE_ATTEMPTS_CONSUMED));
    }

    @Test
    void retakeAssessment_noMaxRetakeAttemptsConfiguredDefaultsToZero() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, null, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.retakeAssessment("assess1", "token", false);

        assertEquals(0, response.getResult().get(Constants.TOTAL_RETAKE_ATTEMPTS_ALLOWED));
        assertEquals(-1, response.getResult().get(Constants.RETAKE_ATTEMPTS_CONSUMED));
    }

    // ---------- readAssessment ----------

    @Test
    void readAssessment_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void readAssessment_editModeEmptyHierarchyReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.fetchHierarchyFromAssessServc(anyString(), anyString())).thenReturn(new HashMap<>());

        SBApiResponse response = service.readAssessment("assess1", "token", true, "ctx1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_HIERARCHY_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void readAssessment_editModeReturnsAssessmentLevelData() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.fetchHierarchyFromAssessServc(anyString(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        SBApiResponse response = service.readAssessment("assess1", "token", true, "ctx1");

        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_practiceQuestionSetReturnsWithoutSaving() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", Constants.PRACTICE_QUESTION_SET, 600, 3, null));

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_firstTimeMissingExpectedDurationReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", null, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_INVALID, response.getParams().getErrmsg());
    }

    @Test
    void readAssessment_firstTimeContextLockedReturnsDefaultResponse() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(new ArrayList<>());
        when(assessUtilServ.validateContextLocking(anyMap(), anyString(), any(), anyString())).thenReturn("locked");

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        assertFalse(response.getResult().containsKey(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_firstTimeSuccess() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(new ArrayList<>());
        when(assessUtilServ.validateContextLocking(anyMap(), anyString(), any(), anyString())).thenReturn("");
        when(assessmentRepository.addUserAssesmentDataToDB(anyString(), anyString(), any(), any(), anyMap(), anyString()))
                .thenReturn(true);

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_firstTimeDbUpdateFailureReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(new ArrayList<>());
        when(assessUtilServ.validateContextLocking(anyMap(), anyString(), any(), anyString())).thenReturn("");
        when(assessmentRepository.addUserAssesmentDataToDB(anyString(), anyString(), any(), any(), anyMap(), anyString()))
                .thenReturn(false);

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_DATA_START_TIME_NOT_UPDATED, response.getParams().getErrmsg());
    }

    @Test
    void readAssessment_existingNotSubmittedReturnsExisting() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> existingDataList = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.END_TIME, new Date(System.currentTimeMillis() + 600000));
        recordItem.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(new HashMap<>()));
        existingDataList.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existingDataList);

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_existingExpiredRetakeCrossedReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 1, null));

        List<Map<String, Object>> existingDataList = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.END_TIME, new Date(System.currentTimeMillis() - 600000));
        recordItem.put(Constants.STATUS, Constants.SUBMITTED);
        existingDataList.add(recordItem);

        List<Map<String, Object>> submittedRecords = new ArrayList<>();
        Map<String, Object> submittedRecord = new HashMap<>();
        submittedRecord.put(Constants.SUBMIT_ASSESSMENT_RESPONSE_KEY, "{}");
        submittedRecords.add(submittedRecord);
        submittedRecords.add(submittedRecord);
        submittedRecords.add(submittedRecord);

        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(existingDataList)
                .thenReturn(submittedRecords);

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_RETRY_ATTEMPTS_CROSSED, response.getParams().getErrmsg());
    }

    @Test
    void readAssessment_existingExpiredSubmittedRefreshesAssessmentSuccessfully() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, null, null));

        List<Map<String, Object>> existingDataList = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.END_TIME, new Date(System.currentTimeMillis() - 600000));
        recordItem.put(Constants.STATUS, Constants.SUBMITTED);
        existingDataList.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existingDataList);
        when(assessUtilServ.validateContextLocking(anyMap(), anyString(), any(), anyString())).thenReturn("");
        when(assessmentRepository.addUserAssesmentDataToDB(anyString(), anyString(), any(), any(), anyMap(), anyString()))
                .thenReturn(true);

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_existingExpiredSubmittedContextLockedSkipsRefresh() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, null, null));

        List<Map<String, Object>> existingDataList = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.END_TIME, new Date(System.currentTimeMillis() - 600000));
        recordItem.put(Constants.STATUS, Constants.SUBMITTED);
        existingDataList.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existingDataList);
        when(assessUtilServ.validateContextLocking(anyMap(), anyString(), any(), anyString())).thenReturn("locked");

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertFalse(response.getResult().containsKey(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_submittedBeforeEndTimeWithRetakeNotCrossedRefreshesAssessment() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 5, null));

        List<Map<String, Object>> existingDataList = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.END_TIME, new Date(System.currentTimeMillis() + 600000));
        recordItem.put(Constants.STATUS, Constants.SUBMITTED);
        existingDataList.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existingDataList);
        when(assessUtilServ.validateContextLocking(anyMap(), anyString(), any(), anyString())).thenReturn("");
        when(assessmentRepository.addUserAssesmentDataToDB(anyString(), anyString(), any(), any(), anyMap(), anyString()))
                .thenReturn(true);

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_exceptionReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- readQuestionList ----------

    @Test
    void readQuestionList_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.readQuestionList(new HashMap<>(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void readQuestionList_missingAssessmentIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.readQuestionList(new HashMap<>(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_ID_KEY_IS_NOT_PRESENT_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_emptyIdentifierListReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");

        SBApiResponse response = service.readQuestionList(requestBody, "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    private Map<String, Object> buildQuestionListRequestBody(List<String> ids) {
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> search = new HashMap<>();
        search.put(Constants.IDENTIFIER, ids);
        request.put(Constants.SEARCH, search);
        requestBody.put(Constants.REQUEST, request);
        return requestBody;
    }

    @Test
    void readQuestionList_practiceSetSuccess() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", Constants.PRACTICE_QUESTION_SET, 600, 3, null));
        Map<String, Object> questionsMap = new HashMap<>();
        questionsMap.put("q1", new HashMap<>());
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(questionsMap);
        when(assessUtilServ.filterQuestionMapDetailV2(any(), any())).thenReturn(new HashMap<>());

        SBApiResponse response = service.readQuestionList(buildQuestionListRequestBody(Arrays.asList("q1")), "token", false);

        assertEquals(1, ((List<?>) response.getResult().get(Constants.QUESTIONS)).size());
    }

    @Test
    void readQuestionList_exceptionReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.readQuestionList(buildQuestionListRequestBody(Arrays.asList("q1")), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void readQuestionList_malformedRequestBodyCausesQuestionIdListException() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        requestBody.put(Constants.REQUEST, "not-a-map");

        SBApiResponse response = service.readQuestionList(requestBody, "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_emptyAssessmentHierarchyReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.readQuestionList(buildQuestionListRequestBody(Arrays.asList("q1")), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_HIERARCHY_READ_FAILED, response.getParams().getErrmsg());
    }

    // ---------- readAssessmentResultV5 ----------

    @Test
    void readAssessmentResultV5_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.readAssessmentResultV5(new HashMap<>(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readAssessmentResultV5_invalidRequestReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.readAssessmentResultV5(new HashMap<>(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    private Map<String, Object> buildReadResultRequest() {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> body = new HashMap<>();
        body.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        body.put(Constants.BATCH_ID, "batch1");
        body.put(Constants.COURSE_ID, "course1");
        request.put(Constants.REQUEST, body);
        return request;
    }

    @Test
    void readAssessmentResultV5_noExistingDataReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.readAssessmentResultV5(buildReadResultRequest(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ASSESSMENT_DATA_NOT_PRESENT, response.getParams().getErrmsg());
    }

    @Test
    void readAssessmentResultV5_statusInProgress() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.readAssessmentResultV5(buildReadResultRequest(), "token");

        assertEquals(true, response.getResult().get(Constants.STATUS_IS_IN_PROGRESS));
    }

    @Test
    void readAssessmentResultV5_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.STATUS, Constants.SUBMITTED);
        Map<String, Object> savedResponse = new HashMap<>();
        savedResponse.put(Constants.OVERALL_RESULT, 90.0);
        recordItem.put(Constants.SUBMIT_ASSESSMENT_RESPONSE_KEY, realMapper.writeValueAsString(savedResponse));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.readAssessmentResultV5(buildReadResultRequest(), "token");

        assertEquals(90.0, response.getResult().get(Constants.OVERALL_RESULT));
    }

    @Test
    void readAssessmentResultV5_exceptionReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.readAssessmentResultV5(buildReadResultRequest(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- saveAssessmentAsync ----------

    private Map<String, Object> buildSubmitRequest(String assessmentId) {
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, assessmentId);
        return submitRequest;
    }

    @Test
    void saveAssessmentAsync_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.saveAssessmentAsync(buildSubmitRequest("assess1"), "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void saveAssessmentAsync_practiceSetReturnsWithoutSaving() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", Constants.PRACTICE_QUESTION_SET, 600, 3, null));

        SBApiResponse response = service.saveAssessmentAsync(buildSubmitRequest("assess1"), "token", false);

        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void saveAssessmentAsync_noExistingDataReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.saveAssessmentAsync(buildSubmitRequest("assess1"), "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void saveAssessmentAsync_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.START_TIME, new Date(System.currentTimeMillis() - 1000));
        recordItem.put(Constants.END_TIME, new Date(System.currentTimeMillis() + 600000));
        recordItem.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(new HashMap<>()));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), any(), any(), any(), any(), anyMap()))
                .thenReturn(true);

        SBApiResponse response = service.saveAssessmentAsync(buildSubmitRequest("assess1"), "token", false);

        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
        assertEquals(true, response.getResult().get("ASSESSMENT_UPDATE"));
    }

    @Test
    void saveAssessmentAsync_updateFailure() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.START_TIME, new Date(System.currentTimeMillis() - 1000));
        recordItem.put(Constants.END_TIME, new Date(System.currentTimeMillis() + 600000));
        recordItem.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(new HashMap<>()));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), any(), any(), any(), any(), anyMap()))
                .thenReturn(false);

        SBApiResponse response = service.saveAssessmentAsync(buildSubmitRequest("assess1"), "token", false);

        assertEquals(false, response.getResult().get("ASSESSMENT_UPDATE"));
    }

    @Test
    void saveAssessmentAsync_expiredReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.START_TIME, new Date(System.currentTimeMillis() - 700000));
        recordItem.put(Constants.END_TIME, new Date(System.currentTimeMillis() - 600000));
        recordItem.put(Constants.STATUS, Constants.SUBMITTED);
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.saveAssessmentAsync(buildSubmitRequest("assess1"), "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void saveAssessmentAsync_exceptionReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.saveAssessmentAsync(buildSubmitRequest("assess1"), "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void saveAssessmentAsync_emptyHierarchyReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.saveAssessmentAsync(buildSubmitRequest("assess1"), "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_HIERARCHY_READ_FAILED, response.getParams().getErrmsg());
    }

    // ---------- readAssessmentSavePoint ----------

    @Test
    void readAssessmentSavePoint_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.readAssessmentSavePoint("assess1", "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readAssessmentSavePoint_practiceSetReturnsWithoutSaving() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", Constants.PRACTICE_QUESTION_SET, 600, 3, null));

        SBApiResponse response = service.readAssessmentSavePoint("assess1", "token", false);

        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessmentSavePoint_noExistingDataReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.readAssessmentSavePoint("assess1", "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_HIERARCHY_SAVE_NOT_AVBL, response.getParams().getErrmsg());
    }

    @Test
    void readAssessmentSavePoint_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.END_TIME, new Date(System.currentTimeMillis() - 600000));
        recordItem.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordItem.put(Constants.ASSESSMENT_SAVE_READ_RESPONSE_KEY, realMapper.writeValueAsString(new HashMap<>()));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.readAssessmentSavePoint("assess1", "token", false);

        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessmentSavePoint_notExpiredReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.END_TIME, new Date(System.currentTimeMillis() + 600000));
        recordItem.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.readAssessmentSavePoint("assess1", "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void readAssessmentSavePoint_exceptionReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.readAssessmentSavePoint("assess1", "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readAssessmentSavePoint_emptyHierarchyReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.readAssessmentSavePoint("assess1", "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_HIERARCHY_READ_FAILED, response.getParams().getErrmsg());
    }

    // ---------- submitAssessmentAsync / submitAssessmentAsyncV6 ----------

    private Map<String, Object> buildSubmitSections() {
        Map<String, Object> submitSection = new HashMap<>();
        submitSection.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> children = new ArrayList<>();
        Map<String, Object> c1 = new HashMap<>();
        c1.put(Constants.IDENTIFIER, "q1");
        Map<String, Object> c2 = new HashMap<>();
        c2.put(Constants.IDENTIFIER, "q2");
        children.add(c1);
        children.add(c2);
        submitSection.put(Constants.CHILDREN, children);
        return submitSection;
    }

    private Map<String, Object> buildFullSubmitRequest() {
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.IDENTIFIER, "assess1");
        submitRequest.put(Constants.COURSE_ID, "course1");
        submitRequest.put(Constants.LANGUAGE, "en");
        List<Map<String, Object>> sections = new ArrayList<>();
        sections.add(buildSubmitSections());
        submitRequest.put(Constants.CHILDREN, sections);
        return submitRequest;
    }

    private List<Map<String, Object>> buildExistingAssessmentRecordForSubmit() throws Exception {
        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.START_TIME, new Date(System.currentTimeMillis() - 1000));

        Map<String, Object> readResponse = new HashMap<>();
        readResponse.put(Constants.START_TIME, System.currentTimeMillis() - 1000);
        List<Map<String, Object>> sections = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        sections.add(section);
        readResponse.put(Constants.CHILDREN, sections);
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(readResponse));
        existing.add(recordItem);
        return existing;
    }

    private void mockCommonSubmitDependencies() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
    }

    @Test
    void submitAssessmentAsync_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.submitAssessmentAsync(new HashMap<>(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_invalidIdentifierReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.submitAssessmentAsync(new HashMap<>(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_ASSESSMENT_ID, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_assessmentLevelSuccess() throws Exception {
        mockCommonSubmitDependencies();
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(true, response.getResult().get(Constants.PASS));
        verify(kafkaProducer).push(anyString(), anyMap());
    }

    @Test
    void submitAssessmentAsync_sectionLevelSuccess() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy(Constants.QUESTION_WEIGHTAGE, "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        assertTrue((Boolean) response.getResult().get(Constants.PASS));
    }

    @Test
    void submitAssessmentAsync_languageMismatchReturnsError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("fr");

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void submitAssessmentAsync_blankLanguageInRequestResolvesFromRecord() throws Exception {
        mockCommonSubmitDependencies();
        Map<String, Object> submitRequest = buildFullSubmitRequest();
        submitRequest.remove(Constants.LANGUAGE);
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals("en", submitRequest.get(Constants.LANGUAGE));
    }

    @Test
    void submitAssessmentAsync_preEnrollmentContextSetsSingleRetakeAttempt() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, "preEnrollmentCtx"));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void submitAssessmentAsync_nonPreEnrollmentContextCategoryCalculatesRetakeCount() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, "someOtherContext"));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void submitAssessmentAsync_nonStandaloneFailedResultStillUpdatesProgress() throws Exception {
        mockCommonSubmitDependencies();
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(10.0, 1, 0, 1));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(false, response.getResult().get(Constants.PASS));
        verify(contentService).updateContentProgress(anyString(), anyMap(), anyString(), any());
    }

    @Test
    void submitAssessmentAsync_practiceCategoryAssessmentLevelLogsOnProgressUpdateFailure() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", Constants.PRACTICE_QUESTION_SET, 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn("FAILED");

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(contentService).updateContentProgress(anyString(), anyMap(), anyString(), any());
        verify(assessmentRepository, org.mockito.Mockito.never())
                .updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
    }

    @Test
    void submitAssessmentAsync_practiceCategorySectionLevelLogsOnProgressUpdateFailure() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy(Constants.QUESTION_WEIGHTAGE, Constants.PRACTICE_QUESTION_SET, 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn("FAILED");

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(contentService).updateContentProgress(anyString(), anyMap(), anyString(), any());
    }

    @Test
    void submitAssessmentAsync_exceptionReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.submitAssessmentAsync(buildSubmitRequest("assess1"), "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void submitAssessmentAsyncV6_assessmentLevelSuccess() throws Exception {
        mockCommonSubmitDependencies();
        when(assessUtilServ.validateQumlAssessmentV3(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsyncV6(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(true, response.getResult().get(Constants.PASS));
    }

    @Test
    void submitAssessmentAsyncV6_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.submitAssessmentAsyncV6(new HashMap<>(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void submitAssessmentAsyncV6_nonPreEnrollmentContextCategoryCalculatesRetakeCount() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, "someOtherContext"));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV3(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsyncV6(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void submitAssessmentAsyncV6_exceptionReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.submitAssessmentAsyncV6(buildSubmitRequest("assess1"), "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- autoPublish / publish ----------

    @Test
    void autoPublish_blankIdentifierReturnsError() {
        SBApiResponse response = service.autoPublish("", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_ASSESSMENT_ID, response.getParams().getErrmsg());
    }

    @Test
    void autoPublish_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.autoPublish("assess1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_USER_TOKEN, response.getParams().getErrmsg());
    }

    @Test
    void autoPublish_publishFailureReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(null);

        SBApiResponse response = service.autoPublish("assess1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.PUBLISH_QUESTION_SET_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void autoPublish_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> publishResponse = new HashMap<>();
        publishResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        publishResponse.put(Constants.RESULT, new HashMap<>());
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(publishResponse);

        List<Map<String, Object>> cassandraResponse = new ArrayList<>();
        Map<String, Object> orgMap = new HashMap<>();
        orgMap.put(Constants.ROOT_ORG_ID, "root1");
        cassandraResponse.add(orgMap);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(cassandraResponse);

        Map<String, Object> updateOrgResponse = new HashMap<>();
        updateOrgResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), anyMap(), anyMap())).thenReturn(updateOrgResponse);

        SBApiResponse response = service.autoPublish("assess1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        verify(producer).push(anyString(), anyString());
    }

    @Test
    void autoPublish_updateOrgFailureReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> publishResponse = new HashMap<>();
        publishResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        publishResponse.put(Constants.RESULT, new HashMap<>());
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(publishResponse);

        List<Map<String, Object>> cassandraResponse = new ArrayList<>();
        Map<String, Object> orgMap = new HashMap<>();
        orgMap.put(Constants.ROOT_ORG_ID, "root1");
        cassandraResponse.add(orgMap);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(cassandraResponse);

        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), anyMap(), anyMap())).thenReturn(new HashMap<>());

        SBApiResponse response = service.autoPublish("assess1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.UPDATE_ORG_WITH_CQF_ID_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void autoPublish_exceptionReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.autoPublish("assess1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void publish_returnsOutboundResponse() {
        Map<String, Object> reviewResponse = new HashMap<>();
        reviewResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        doReturn(reviewResponse).when(outboundRequestHandlerService).fetchResultUsingPost(anyString(), anyMap(), anyMap());

        Map<String, Object> result = service.publish("assess1", "token");

        assertEquals(Constants.OK, result.get(Constants.RESPONSE_CODE));
    }

    // ---------- standalone helper methods ----------

    @Test
    void createResponseMapWithProperStructure_withResultMap() {
        Map<String, Object> hierarchySection = buildSection("normal");
        Map<String, Object> resultMap = buildResultMap(50.0, 1, 1, 0);

        Map<String, Object> result = service.createResponseMapWithProperStructure(hierarchySection, resultMap);

        assertEquals(50.0, result.get(Constants.RESULT));
        assertEquals(true, result.get(Constants.PASS));
    }

    @Test
    void createResponseMapWithProperStructure_withEmptyResultMap() {
        Map<String, Object> hierarchySection = buildSection("normal");
        hierarchySection.put(Constants.CHILDREN, Arrays.asList("q1", "q2"));

        Map<String, Object> result = service.createResponseMapWithProperStructure(hierarchySection, new HashMap<>());

        assertEquals(0.0, result.get(Constants.RESULT));
        assertEquals(2, result.get(Constants.TOTAL));
        assertEquals(false, result.get(Constants.PASS));
    }

    @Test
    void generateMarkMap_extractsMarksForQuestion() {
        Map<String, Map<String, Object>> qSectionSchemeMap = new HashMap<>();
        Map<String, Object> proficiencyMap = new HashMap<>();
        proficiencyMap.put("marksForQuestion", 5);
        proficiencyMap.put("otherKey", "ignored");
        qSectionSchemeMap.put("EASY", proficiencyMap);

        Map<String, Integer> markMap = service.generateMarkMap(qSectionSchemeMap);

        assertEquals(5, markMap.get("EASY"));
    }

    @Test
    void shuffleQuestions_returnsSameElementsDifferentList() {
        List<Map<String, Object>> questions = new ArrayList<>();
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        questions.add(q1);

        List<Map<String, Object>> shuffled = AssessmentServiceV5Impl.shuffleQuestions(questions);

        assertEquals(1, shuffled.size());
        assertNotNull(shuffled.get(0).get(Constants.IDENTIFIER));
    }

    // ---------- readAssessmentResultV5 - missing fields branch ----------

    @Test
    void readAssessmentResultV5_missingMandatoryFieldsReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> body = new HashMap<>();
        body.put(Constants.ASSESSMENT_ID_KEY, "assess1");
        request.put(Constants.REQUEST, body);

        SBApiResponse response = service.readAssessmentResultV5(request, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains(Constants.BATCH_ID));
        assertTrue(response.getParams().getErrmsg().contains(Constants.COURSE_ID));
    }

    // ---------- readQuestionList - non-practice branches ----------

    @Test
    void readQuestionList_nonPracticeSuccess() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        Map<String, Object> savedAssessment = new HashMap<>();
        savedAssessment.put(Constants.PRIMARY_CATEGORY, "Course Assessment");
        List<Map<String, Object>> sections = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        sections.add(section);
        savedAssessment.put(Constants.CHILDREN, sections);
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(savedAssessment));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        Map<String, Object> questionsMap = new HashMap<>();
        questionsMap.put("q1", new HashMap<>());
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(questionsMap);
        when(assessUtilServ.filterQuestionMapDetailV2(any(), any())).thenReturn(new HashMap<>());

        SBApiResponse response = service.readQuestionList(buildQuestionListRequestBody(Arrays.asList("q1")), "token", false);

        assertEquals(1, ((List<?>) response.getResult().get(Constants.QUESTIONS)).size());
    }

    @Test
    void readQuestionList_noExistingUserDataReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.readQuestionList(buildQuestionListRequestBody(Arrays.asList("q1")), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ASSESSMENT_DATA_NOT_PRESENT, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_mismatchedQuestionIdsReturnsError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        Map<String, Object> savedAssessment = new HashMap<>();
        savedAssessment.put(Constants.PRIMARY_CATEGORY, "Course Assessment");
        List<Map<String, Object>> sections = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("qOther"));
        sections.add(section);
        savedAssessment.put(Constants.CHILDREN, sections);
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(savedAssessment));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.readQuestionList(buildQuestionListRequestBody(Arrays.asList("q1")), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.THE_QUESTIONS_IDS_PROVIDED_DONT_MATCH, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_blankSavedAssessmentReturnsAssessmentIdInvalid() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(new HashMap<>()));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.readQuestionList(buildQuestionListRequestBody(Arrays.asList("q1")), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_ID_INVALID, response.getParams().getErrmsg());
    }

    // ---------- submitAssessmentAsync - validateSubmitAssessmentRequest branches ----------

    @Test
    void submitAssessmentAsync_emptyAssessmentHierarchyReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.READ_ASSESSMENT_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_missingStartTimeReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        List<Map<String, Object>> existing = new ArrayList<>();
        existing.add(new HashMap<>());
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.READ_ASSESSMENT_START_TIME_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_expiredSubmissionReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.START_TIME, new Date(System.currentTimeMillis() - 10_000_000));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_SUBMIT_EXPIRED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_wrongSectionDetailsReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.START_TIME, new Date(System.currentTimeMillis() - 1000));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        Map<String, Object> submitRequest = buildFullSubmitRequest();
        Map<String, Object> wrongSection = new HashMap<>();
        wrongSection.put(Constants.IDENTIFIER, "wrongSection");
        submitRequest.put(Constants.CHILDREN, Arrays.asList(wrongSection));

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.WRONG_SECTION_DETAILS, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_blankSavedQuestionSetReturnsQuestionReadFailed() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.START_TIME, new Date(System.currentTimeMillis() - 1000));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_SUBMIT_QUESTION_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void submitAssessmentAsync_mismatchedQuestionIdsReturnsError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.START_TIME, new Date(System.currentTimeMillis() - 1000));
        Map<String, Object> readResponse = new HashMap<>();
        List<Map<String, Object>> sections = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("qOtherOnly"));
        sections.add(section);
        readResponse.put(Constants.CHILDREN, sections);
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(readResponse));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ASSESSMENT_SUBMIT_INVALID_QUESTION, response.getParams().getErrmsg());
    }

    // ---------- writeDataToDatabaseAndTriggerKafkaEvent branches via submitAssessmentAsync ----------

    @Test
    void submitAssessmentAsync_standaloneFailedResultSkipsProgressUpdate() throws Exception {
        mockCommonSubmitDependencies();
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Standalone Assessment");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(10.0, 1, 0, 1));
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(false, response.getResult().get(Constants.PASS));
        verify(contentService, org.mockito.Mockito.never())
                .updateContentProgress(anyString(), anyMap(), anyString(), any());
        verify(kafkaProducer, org.mockito.Mockito.never()).push(anyString(), anyMap());
    }

    @Test
    void submitAssessmentAsync_dbUpdateFailureSkipsKafkaEvent() throws Exception {
        mockCommonSubmitDependencies();
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(false);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer, org.mockito.Mockito.never()).push(anyString(), anyMap());
    }

    @Test
    void submitAssessmentAsync_blankExistingReadResponseSkipsDbWrite() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.START_TIME, new Date(System.currentTimeMillis() - 1000));
        Map<String, Object> readResponse = new HashMap<>();
        List<Map<String, Object>> sections = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Arrays.asList("q1", "q2"));
        sections.add(section);
        readResponse.put(Constants.CHILDREN, sections);
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, realMapper.writeValueAsString(readResponse));
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(assessmentRepository, org.mockito.Mockito.never())
                .updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
    }

    @Test
    void submitAssessmentAsync_competencyAssessmentPushesCompetencyToKafka() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Competency Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        Map<String, Object> submitRequest = buildFullSubmitRequest();
        submitRequest.put("competencies_v3", "[{\"id\":\"c1\"}]");

        SBApiResponse response = service.submitAssessmentAsync(submitRequest, "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer).push(anyString(), anyMap());
    }

    // ---------- calculateSectionFinalResults - both correct and incorrect present ----------

    @Test
    void submitAssessmentAsync_sectionLevelWithCorrectAndIncorrectCalculatesPercentage() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy(Constants.QUESTION_WEIGHTAGE, "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(60.0, 0, 1, 1));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(50.0, response.getResult().get(Constants.OVERALL_RESULT));
    }

    // ---------- processRandomizationForQuestions via readAssessment practice path ----------

    @Test
    void readAssessment_practiceWeightageAppliesRandomization() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy(Constants.QUESTION_WEIGHTAGE, Constants.PRACTICE_QUESTION_SET, 600, 3, null));

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        Map<String, Object> questionSet = (Map<String, Object>) response.getResult().get(Constants.QUESTION_SET);
        List<Map<String, Object>> children = (List<Map<String, Object>>) questionSet.get(Constants.CHILDREN);
        List<String> childNodes = (List<String>) children.get(0).get(Constants.CHILD_NODES);
        assertEquals(1, childNodes.size());
    }

    @Test
    void readAssessment_practiceWeightageNoLimitReturnsAllQuestions() {
        Map<String, Object> hierarchy = buildHierarchy(Constants.QUESTION_WEIGHTAGE, Constants.PRACTICE_QUESTION_SET, 600, 3, null);
        List<Map<String, Object>> sections = (List<Map<String, Object>>) hierarchy.get(Constants.CHILDREN);
        Map<String, Map<String, Object>> sectionLevelDef = (Map<String, Map<String, Object>>) sections.get(0).get(Constants.SECTION_LEVEL_DEFINITION);
        sectionLevelDef.get("EASY").put(Constants.NO_OF_QUESTIONS, 0);

        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(hierarchy);

        SBApiResponse response = service.readAssessment("assess1", "token", false, "ctx1");

        Map<String, Object> questionSet = (Map<String, Object>) response.getResult().get(Constants.QUESTION_SET);
        List<Map<String, Object>> children = (List<Map<String, Object>>) questionSet.get(Constants.CHILDREN);
        List<String> childNodes = (List<String>) children.get(0).get(Constants.CHILD_NODES);
        assertEquals(2, childNodes.size());
    }

    // ---------- saveAssessmentAsync / readAssessmentSavePoint / readQuestionList - editMode branches ----------

    @Test
    void saveAssessmentAsync_editModeReturnsAssessmentLevelData() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.fetchHierarchyFromAssessServc(anyString(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        SBApiResponse response = service.saveAssessmentAsync(buildSubmitRequest("assess1"), "token", true);

        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessmentSavePoint_editModeReturnsAssessmentLevelData() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.fetchHierarchyFromAssessServc(anyString(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));

        SBApiResponse response = service.readAssessmentSavePoint("assess1", "token", true);

        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readQuestionList_editModeSkipsUserDataValidation() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        Map<String, Object> questionsMap = new HashMap<>();
        questionsMap.put("q1", new HashMap<>());
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(questionsMap);
        when(assessUtilServ.filterQuestionMapDetailV2(any(), any())).thenReturn(new HashMap<>());

        SBApiResponse response = service.readQuestionList(buildQuestionListRequestBody(Arrays.asList("q1")), "token", true);

        assertEquals(1, ((List<?>) response.getResult().get(Constants.QUESTIONS)).size());
    }

    // ---------- submitAssessmentAsync - editMode skips persisting results ----------

    @Test
    void submitAssessmentAsync_editModeSkipsPersistingResults() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV2(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));

        SBApiResponse response = service.submitAssessmentAsync(buildFullSubmitRequest(), "token", true);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(assessmentRepository, org.mockito.Mockito.never())
                .updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
        verify(kafkaProducer, org.mockito.Mockito.never()).push(anyString(), anyMap());
    }

    // ---------- submitAssessmentAsyncV6 - additional branch coverage ----------

    @Test
    void submitAssessmentAsyncV6_sectionLevelSuccess() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy(Constants.QUESTION_WEIGHTAGE, "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV3(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsyncV6(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        assertTrue((Boolean) response.getResult().get(Constants.PASS));
    }

    @Test
    void submitAssessmentAsyncV6_languageMismatchReturnsError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", "Course Assessment", 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("fr");

        SBApiResponse response = service.submitAssessmentAsyncV6(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void submitAssessmentAsyncV6_blankLanguageInRequestResolvesFromRecord() throws Exception {
        mockCommonSubmitDependencies();
        Map<String, Object> submitRequest = buildFullSubmitRequest();
        submitRequest.remove(Constants.LANGUAGE);
        when(assessUtilServ.validateQumlAssessmentV3(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn(Constants.SUCCESS);
        when(assessmentRepository.updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any()))
                .thenReturn(true);

        SBApiResponse response = service.submitAssessmentAsyncV6(submitRequest, "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals("en", submitRequest.get(Constants.LANGUAGE));
    }

    @Test
    void submitAssessmentAsyncV6_practiceCategoryLogsOnProgressUpdateFailure() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString()))
                .thenReturn(buildHierarchy("normal", Constants.PRACTICE_QUESTION_SET, 600, 3, null));
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString()))
                .thenReturn(buildExistingAssessmentRecordForSubmit());
        when(assessUtilServ.readAssessmentRecord(anyString(), anyList())).thenReturn("en");
        when(assessUtilServ.readContentRecord(anyString(), anyList())).thenReturn("course1-resolved");
        Map<String, Object> courseCategoryMap = new HashMap<>();
        courseCategoryMap.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContent(anyString())).thenReturn(courseCategoryMap);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), anyBoolean(), anyString())).thenReturn(new HashMap<>());
        when(assessUtilServ.validateQumlAssessmentV3(anyMap(), anyList(), anyList(), anyMap()))
                .thenReturn(buildResultMap(80.0, 0, 2, 0));
        when(contentService.updateContentProgress(anyString(), anyMap(), anyString(), any())).thenReturn("FAILED");

        SBApiResponse response = service.submitAssessmentAsyncV6(buildFullSubmitRequest(), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(contentService).updateContentProgress(anyString(), anyMap(), anyString(), any());
        verify(assessmentRepository, org.mockito.Mockito.never())
                .updateUserAssesmentDataToDB(anyString(), anyString(), anyMap(), anyMap(), anyString(), any(), any());
    }

    // ---------- readAssessmentResultV5 - additional branch coverage ----------

    @Test
    void readAssessmentResultV5_emptyRequestBodyReturnsInvalidRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.readAssessmentResultV5(request, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_REQUEST, response.getParams().getErrmsg());
    }

    @Test
    void readAssessmentResultV5_blankLatestResponseReturnsEmptyResult() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.STATUS, Constants.SUBMITTED);
        existing.add(recordItem);
        when(assessUtilServ.readUserSubmittedAssessmentRecords(anyString(), anyString())).thenReturn(existing);

        SBApiResponse response = service.readAssessmentResultV5(buildReadResultRequest(), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNull(response.getResult().get(Constants.OVERALL_RESULT));
    }
}
