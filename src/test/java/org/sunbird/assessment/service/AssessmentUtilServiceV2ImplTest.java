package org.sunbird.assessment.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AssessmentUtilServiceV2ImplTest {

    @Mock private CbExtServerProperties serverProperties;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private ContentService contentService;

    private AssessmentUtilServiceV2Impl service;
    private ObjectMapper realMapper;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        realMapper = new ObjectMapper();
        service = new AssessmentUtilServiceV2Impl(
                serverProperties, outboundRequestHandlerService, realMapper,
                cassandraOperation, redisCacheMgr, contentService);

        when(serverProperties.getAssessmentQuestionParams()).thenReturn(Arrays.asList(
                Constants.IDENTIFIER, Constants.PRIMARY_CATEGORY, Constants.QUESTION_TYPE));
        when(serverProperties.getAssessmentHost()).thenReturn("http://assessment-host");
        when(serverProperties.getAssessmentQuestionListPath()).thenReturn("/question/list");
        when(serverProperties.getSbApiKey()).thenReturn("apikey");
        when(serverProperties.getAssessmentHierarchyReadPath()).thenReturn("/hierarchy/{identifier}");
        when(serverProperties.getAssessmentHierarchyNameSpace()).thenReturn("sunbird");
        when(serverProperties.getAssessmentHierarchyTable()).thenReturn("assessment_hierarchy");
        when(serverProperties.getRedisQuestionsReadTimeOut()).thenReturn(3600);
        when(serverProperties.getAssessmentUserSubmitDataTable()).thenReturn("user_assessment_data");
        when(serverProperties.getRedisWheeboxKey()).thenReturn("wheebox_key");
        when(serverProperties.getContentHost()).thenReturn("http://content-host");
        when(serverProperties.getContentReadEndPoint()).thenReturn("/content/read");
    }


    // ---------- builders ----------

    private Map<String, Object> buildMcqOption(String index, String value, Object answer) {
        Map<String, Object> option = new HashMap<>();
        option.put(Constants.INDEX, index);
        Map<String, Object> valueObj = new HashMap<>();
        valueObj.put(Constants.VALUE, value);
        option.put(Constants.VALUE, valueObj);
        option.put(Constants.ANSWER, answer);
        return option;
    }

    private Map<String, Object> buildAnswerKeyMcqQuestion(String id, String correctIndex, String level) {
        Map<String, Object> q = new HashMap<>();
        q.put(Constants.IDENTIFIER, id);
        q.put(Constants.QUESTION_TYPE, Constants.MCQ_SCA);
        q.put(Constants.QUESTION_LEVEL, level);
        Map<String, Object> editorState = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(buildMcqOption(correctIndex, correctIndex, true));
        options.add(buildMcqOption("other", "otherVal", false));
        editorState.put(Constants.OPTIONS, options);
        q.put(Constants.EDITOR_STATE, editorState);
        return q;
    }

    private Map<String, Object> buildSubmittedMcqOption(String index, boolean selected) {
        Map<String, Object> option = new HashMap<>();
        option.put(Constants.INDEX, index);
        option.put(Constants.SELECTED_ANSWER, selected);
        return option;
    }

    private Map<String, Object> buildUserMcqQuestion(String id, String selectedIndex) {
        Map<String, Object> q = new HashMap<>();
        q.put(Constants.IDENTIFIER, id);
        q.put(Constants.QUESTION_TYPE, Constants.MCQ_SCA);
        Map<String, Object> editorState = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(buildSubmittedMcqOption(selectedIndex, true));
        options.add(buildSubmittedMcqOption("unselected", false));
        editorState.put(Constants.OPTIONS, options);
        q.put(Constants.EDITOR_STATE, editorState);
        return q;
    }

    private Map<String, Object> buildUserQuestionNoType(String id) {
        Map<String, Object> q = new HashMap<>();
        q.put(Constants.IDENTIFIER, id);
        return q;
    }

    // ---------- validateQumlAssessment (V1) ----------

    @Test
    void validateQumlAssessment_correctAnswer() {
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "idx1"));

        Map<String, Object> result = service.validateQumlAssessment(originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
        assertEquals(0, result.get(Constants.INCORRECT));
        assertEquals(0, result.get(Constants.BLANK));
        assertEquals(100.0, result.get(Constants.RESULT));
    }

    @Test
    void validateQumlAssessment_incorrectAnswer() {
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "other"));

        Map<String, Object> result = service.validateQumlAssessment(originalQuestionList, userQuestionList, questionMap);

        assertEquals(0, result.get(Constants.CORRECT));
        assertEquals(1, result.get(Constants.INCORRECT));
    }

    @Test
    void validateQumlAssessment_blankAnswer() {
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserQuestionNoType("q1"));

        Map<String, Object> result = service.validateQumlAssessment(originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
    }

    @Test
    void validateQumlAssessment_skippedQuestionIncrementsBlank() {
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        questionMap.put("q2", buildAnswerKeyMcqQuestion("q2", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1", "q2");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "idx1"));

        Map<String, Object> result = service.validateQumlAssessment(originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
        assertEquals(1, result.get(Constants.BLANK));
    }

    @Test
    void validateQumlAssessment_exceptionReturnsEmptyMap() {
        Map<String, Object> result = service.validateQumlAssessment(null, new ArrayList<>(), new HashMap<>());

        assertTrue(result.isEmpty());
    }

    private Map<String, Object> buildMtfOption(String value, String answer) {
        Map<String, Object> option = new HashMap<>();
        Map<String, Object> valueObj = new HashMap<>();
        valueObj.put(Constants.VALUE, value);
        option.put(Constants.VALUE, valueObj);
        option.put(Constants.ANSWER, answer);
        return option;
    }

    private Map<String, Object> buildMtfAnswerKeyQuestion(String id) {
        Map<String, Object> q = new HashMap<>();
        q.put(Constants.IDENTIFIER, id);
        q.put(Constants.QUESTION_TYPE, Constants.MTF);
        Map<String, Object> editorState = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(buildMtfOption("A", "x"));
        options.add(buildMtfOption("B", "y"));
        editorState.put(Constants.OPTIONS, options);
        q.put(Constants.EDITOR_STATE, editorState);
        return q;
    }

    private Map<String, Object> buildMtfUserOption(String index, String selectedAnswer) {
        Map<String, Object> option = new HashMap<>();
        option.put(Constants.INDEX, index);
        option.put(Constants.SELECTED_ANSWER, selectedAnswer);
        return option;
    }

    private Map<String, Object> buildMtfUserQuestion(String id) {
        Map<String, Object> q = new HashMap<>();
        q.put(Constants.IDENTIFIER, id);
        q.put(Constants.QUESTION_TYPE, Constants.MTF);
        Map<String, Object> editorState = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(buildMtfUserOption("A", "x"));
        options.add(buildMtfUserOption("B", "y"));
        editorState.put(Constants.OPTIONS, options);
        q.put(Constants.EDITOR_STATE, editorState);
        return q;
    }

    @Test
    void validateQumlAssessment_mtfMultiOptionCorrectAnswerSortsAndMatches() {
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildMtfAnswerKeyQuestion("q1"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildMtfUserQuestion("q1"));

        Map<String, Object> result = service.validateQumlAssessment(originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
        assertEquals(0, result.get(Constants.INCORRECT));
    }

    private Map<String, Object> buildFtbAnswerKeyQuestion(String id, String answerText) {
        Map<String, Object> q = new HashMap<>();
        q.put(Constants.IDENTIFIER, id);
        q.put(Constants.QUESTION_TYPE, Constants.FTB);
        Map<String, Object> editorState = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> option = new HashMap<>();
        option.put(Constants.ANSWER, true);
        Map<String, Object> valueObj = new HashMap<>();
        valueObj.put(Constants.BODY, answerText);
        option.put(Constants.VALUE, valueObj);
        options.add(option);
        editorState.put(Constants.OPTIONS, options);
        q.put(Constants.EDITOR_STATE, editorState);
        return q;
    }

    private Map<String, Object> buildFtbUserQuestion(String id, String selectedAnswer) {
        Map<String, Object> q = new HashMap<>();
        q.put(Constants.IDENTIFIER, id);
        q.put(Constants.QUESTION_TYPE, Constants.FTB);
        Map<String, Object> editorState = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> option = new HashMap<>();
        option.put(Constants.SELECTED_ANSWER, selectedAnswer);
        options.add(option);
        editorState.put(Constants.OPTIONS, options);
        q.put(Constants.EDITOR_STATE, editorState);
        return q;
    }

    @Test
    void validateQumlAssessment_ftbCorrectAnswerMatches() {
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildFtbAnswerKeyQuestion("q1", "blue"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildFtbUserQuestion("q1", "blue"));

        Map<String, Object> result = service.validateQumlAssessment(originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
    }

    private Map<String, Object> buildLegacyAnswerKeyQuestion(String id, String correctOptionId) {
        Map<String, Object> q = new HashMap<>();
        q.put(Constants.IDENTIFIER, id);
        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> opt1 = new HashMap<>();
        opt1.put(Constants.IS_CORRECT, true);
        opt1.put(Constants.OPTION_ID, correctOptionId);
        options.add(opt1);
        q.put(Constants.OPTIONS, options);
        return q;
    }

    @Test
    void validateQumlAssessment_legacyAnswerKeyWithoutQuestionTypeMatchesCorrectOption() {
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildLegacyAnswerKeyQuestion("q1", "0"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "0"));

        Map<String, Object> result = service.validateQumlAssessment(originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
    }

    // ---------- validateQumlAssessmentV2 ----------

    private Map<String, Object> buildQuestionSetDetailsMap(String assessmentType, Integer minPassPercent, int totalMarks,
                                                            Map<String, Object> sectionScheme, String negativeMarking) {
        Map<String, Object> map = new HashMap<>();
        map.put(Constants.ASSESSMENT_TYPE, assessmentType);
        if (minPassPercent != null) {
            map.put(Constants.MINIMUM_PASS_PERCENTAGE, minPassPercent);
        }
        map.put(Constants.TOTAL_MARKS, totalMarks);
        if (sectionScheme != null) {
            map.put(Constants.QUESTION_SECTION_SCHEME, sectionScheme);
        }
        if (negativeMarking != null) {
            map.put(Constants.NEGATIVE_MARKING_PERCENTAGE, negativeMarking);
        }
        return map;
    }

    @Test
    void validateQumlAssessmentV2_questionWeightageCorrectAnswer() {
        Map<String, Object> sectionScheme = new HashMap<>();
        sectionScheme.put("EASY", 5);
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, 40, 10, sectionScheme, "0%");

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "idx1"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
        assertEquals(5.0, result.get(Constants.SECTION_MARKS));
        assertEquals(50.0, result.get(Constants.RESULT));
        assertEquals(Constants.PASS, result.get(Constants.SECTION_RESULT));
    }

    @Test
    void validateQumlAssessmentV2_questionWeightageIncorrectAnswerWithNegativeMarking() {
        Map<String, Object> sectionScheme = new HashMap<>();
        sectionScheme.put("EASY", 10);
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, 40, 10, sectionScheme, "25%");

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "other"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.INCORRECT));
        assertEquals(-2.5, result.get(Constants.SECTION_MARKS));
        assertEquals(Constants.FAIL, result.get(Constants.SECTION_RESULT));
    }

    private Map<String, Object> buildOptionWeightageAnswerKeyQuestion(String id, String index, int weight) {
        Map<String, Object> q = new HashMap<>();
        q.put(Constants.IDENTIFIER, id);
        q.put(Constants.QUESTION_TYPE, Constants.MCQ_MCA_W);
        Map<String, Object> editorState = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(buildMcqOption(index, index, weight));
        editorState.put(Constants.OPTIONS, options);
        q.put(Constants.EDITOR_STATE, editorState);
        return q;
    }

    private Map<String, Object> buildOptionWeightageUserQuestion(String id, String index) {
        Map<String, Object> q = new HashMap<>();
        q.put(Constants.IDENTIFIER, id);
        q.put(Constants.QUESTION_TYPE, Constants.MCQ_MCA_W);
        Map<String, Object> editorState = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> option = new HashMap<>();
        option.put(Constants.INDEX, index);
        options.add(option);
        editorState.put(Constants.OPTIONS, options);
        q.put(Constants.EDITOR_STATE, editorState);
        return q;
    }

    @Test
    void validateQumlAssessmentV2_optionWeightageSuccess() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.OPTION_WEIGHTAGE, 0, 10, null, null);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildOptionWeightageAnswerKeyQuestion("q1", "0", 5));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildOptionWeightageUserQuestion("q1", "0"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(5.0, result.get(Constants.SECTION_MARKS));
        assertEquals(Constants.PASS, result.get(Constants.SECTION_RESULT));
        assertEquals(0, result.get(Constants.TOTAL));
    }

    @Test
    void validateQumlAssessmentV2_exceptionReturnsEmptyMap() {
        Map<String, Object> result = service.validateQumlAssessmentV2(new HashMap<>(), Arrays.asList("q1"), new ArrayList<>(), new HashMap<>());

        assertTrue(result.isEmpty());
    }

    // ---------- validateQumlAssessmentV3 ----------

    @Test
    void validateQumlAssessmentV3_questionWeightageCorrectAnswer() {
        Map<String, Object> sectionScheme = new HashMap<>();
        sectionScheme.put("EASY", 5);
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, 40, 10, sectionScheme, "0%");

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "idx1"));

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
        assertEquals(5.0, result.get(Constants.SECTION_MARKS));
        assertEquals(Constants.PASS, result.get(Constants.SECTION_RESULT));
    }

    @Test
    void validateQumlAssessmentV3_exceptionReturnsEmptyMap() {
        Map<String, Object> result = service.validateQumlAssessmentV3(new HashMap<>(), Arrays.asList("q1"), new ArrayList<>(), new HashMap<>());

        assertTrue(result.isEmpty());
    }

    // ---------- fetchQuestionIdentifierValue / readQuestionDetails ----------

    private Map<String, Object> buildQuestionListApiResponse(String responseCode, List<Map<String, Object>> questions) {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESPONSE_CODE, responseCode);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.QUESTIONS, questions);
        response.put(Constants.RESULT, result);
        return response;
    }

    @Test
    void fetchQuestionIdentifierValue_emptyListReturnsEmptyString() throws Exception {
        String result = service.fetchQuestionIdentifierValue(new ArrayList<>(), new ArrayList<>(), Constants.PRACTICE_QUESTION_SET);

        assertEquals("", result);
    }

    @Test
    void fetchQuestionIdentifierValue_success() throws Exception {
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        q1.put(Constants.PRIMARY_CATEGORY, "MCQ");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(buildQuestionListApiResponse(Constants.OK, Arrays.asList(q1)));

        List<Object> questionList = new ArrayList<>();
        String result = service.fetchQuestionIdentifierValue(Arrays.asList("q1"), questionList, "Course Assessment");

        assertEquals("", result);
        assertEquals(1, questionList.size());
    }

    @Test
    void fetchQuestionIdentifierValue_failureResponseCode() throws Exception {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(buildQuestionListApiResponse("FAILED", new ArrayList<>()));

        String result = service.fetchQuestionIdentifierValue(Arrays.asList("q1"), new ArrayList<>(), "Course Assessment");

        assertTrue(result.contains("Failed to get Question Details"));
    }

    @Test
    void readQuestionDetails_success() {
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(buildQuestionListApiResponse(Constants.OK, Arrays.asList(q1)));

        List<Map<String, Object>> result = service.readQuestionDetails(Arrays.asList("q1", "q2"));

        assertEquals(1, result.size());
    }

    @Test
    void readQuestionDetails_chunksLargeIdentifierLists() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(buildQuestionListApiResponse(Constants.OK, new ArrayList<>()));

        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            ids.add("q" + i);
        }
        List<Map<String, Object>> result = service.readQuestionDetails(ids);

        assertEquals(2, result.size());
    }

    @Test
    void readQuestionDetails_exceptionReturnsEmptyList() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("boom"));

        List<Map<String, Object>> result = service.readQuestionDetails(Arrays.asList("q1"));

        assertTrue(result.isEmpty());
    }

    // ---------- filterQuestionMapDetail / filterQuestionMapDetailV2 ----------

    @Test
    void filterQuestionMapDetail_practiceSetIncludesEditorState() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.EDITOR_STATE, new HashMap<>());

        Map<String, Object> result = service.filterQuestionMapDetail(questionMapResponse, Constants.PRACTICE_QUESTION_SET);

        assertTrue(result.containsKey(Constants.EDITOR_STATE));
    }

    @Test
    void filterQuestionMapDetail_includesChoicesWhenNotFtb() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.PRIMARY_CATEGORY, "MCQ");
        Map<String, Object> choices = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(new HashMap<>());
        choices.put(Constants.OPTIONS, options);
        questionMapResponse.put(Constants.CHOICES, choices);

        Map<String, Object> result = service.filterQuestionMapDetail(questionMapResponse, "Course Assessment");

        assertTrue(result.containsKey(Constants.CHOICES));
    }

    @Test
    void filterQuestionMapDetail_includesRhsChoicesForMtf() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.PRIMARY_CATEGORY, Constants.MTF_QUESTION);
        questionMapResponse.put(Constants.RHS_CHOICES, new ArrayList<>(Arrays.asList("a", "b")));

        Map<String, Object> result = service.filterQuestionMapDetail(questionMapResponse, "Course Assessment");

        assertTrue(result.containsKey(Constants.RHS_CHOICES));
    }

    @Test
    void filterQuestionMapDetailV2_includesChoices() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.PRIMARY_CATEGORY, "MCQ");
        Map<String, Object> choices = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(new HashMap<>());
        choices.put(Constants.OPTIONS, options);
        questionMapResponse.put(Constants.CHOICES, choices);

        Map<String, Object> result = service.filterQuestionMapDetailV2(questionMapResponse, "Course Assessment");

        assertTrue(result.containsKey(Constants.CHOICES));
    }

    // ---------- getReadHierarchyApiResponse / fetchHierarchyFromAssessServc ----------

    @Test
    void getReadHierarchyApiResponse_success() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        doReturn(apiResponse).when(outboundRequestHandlerService).fetchUsingGetWithHeaders(anyString(), anyMap());

        Map<String, Object> result = service.getReadHierarchyApiResponse("assess1", "token");

        assertEquals(Constants.OK, result.get(Constants.RESPONSE_CODE));
    }

    @Test
    void getReadHierarchyApiResponse_exceptionReturnsEmptyMap() {
        doThrow(new RuntimeException("boom")).when(outboundRequestHandlerService).fetchUsingGetWithHeaders(anyString(), anyMap());

        Map<String, Object> result = service.getReadHierarchyApiResponse("assess1", "token");

        assertTrue(result.isEmpty());
    }

    @Test
    void fetchHierarchyFromAssessServc_success() {
        Map<String, Object> questionSet = new HashMap<>();
        questionSet.put(Constants.IDENTIFIER, "assess1");
        Map<String, Object> resultWrapper = new HashMap<>();
        resultWrapper.put(Constants.QUESTION_SET, questionSet);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        apiResponse.put(Constants.RESULT, resultWrapper);
        doReturn(apiResponse).when(outboundRequestHandlerService).fetchUsingGetWithHeaders(anyString(), anyMap());

        Map<String, Object> result = service.fetchHierarchyFromAssessServc("assess1", "token");

        assertEquals("assess1", result.get(Constants.IDENTIFIER));
    }

    @Test
    void fetchHierarchyFromAssessServc_nonOkResponseThrows() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "FAILED");
        doReturn(apiResponse).when(outboundRequestHandlerService).fetchUsingGetWithHeaders(anyString(), anyMap());

        assertThrows(RuntimeException.class, () -> service.fetchHierarchyFromAssessServc("assess1", "token"));
    }

    // ---------- readAssessmentHierarchyFromCache ----------

    @Test
    void readAssessmentHierarchyFromCache_editModeDelegates() {
        Map<String, Object> questionSet = new HashMap<>();
        questionSet.put(Constants.IDENTIFIER, "assess1");
        Map<String, Object> resultWrapper = new HashMap<>();
        resultWrapper.put(Constants.QUESTION_SET, questionSet);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        apiResponse.put(Constants.RESULT, resultWrapper);
        doReturn(apiResponse).when(outboundRequestHandlerService).fetchUsingGetWithHeaders(anyString(), anyMap());

        Map<String, Object> result = service.readAssessmentHierarchyFromCache("assess1", true, "token");

        assertEquals("assess1", result.get(Constants.IDENTIFIER));
    }

    @Test
    void readAssessmentHierarchyFromCache_cacheDisabledCassandraHit() throws Exception {
        when(serverProperties.qListFromCacheEnabled()).thenReturn(false);
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        List<Map<String, Object>> hierarchyList = new ArrayList<>();
        Map<String, Object> entry = new HashMap<>();
        entry.put(Constants.HIERARCHY, realMapper.writeValueAsString(hierarchy));
        hierarchyList.add(entry);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(hierarchyList);

        Map<String, Object> result = service.readAssessmentHierarchyFromCache("assess1", false, "token");

        assertEquals("assess1", result.get(Constants.IDENTIFIER));
        verify(redisCacheMgr).putCache(anyString(), anyMap(), anyInt());
    }

    @Test
    void readAssessmentHierarchyFromCache_cacheDisabledCassandraEmptyReturnsEmptyMap() {
        when(serverProperties.qListFromCacheEnabled()).thenReturn(false);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());

        Map<String, Object> result = service.readAssessmentHierarchyFromCache("assess1", false, "token");

        assertTrue(result.isEmpty());
    }

    @Test
    void readAssessmentHierarchyFromCache_cacheHit() throws Exception {
        when(serverProperties.qListFromCacheEnabled()).thenReturn(true);
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.IDENTIFIER, "assess1");
        when(redisCacheMgr.getCache(anyString())).thenReturn(realMapper.writeValueAsString(hierarchy));

        Map<String, Object> result = service.readAssessmentHierarchyFromCache("assess1", false, "token");

        assertEquals("assess1", result.get(Constants.IDENTIFIER));
    }

    @Test
    void readAssessmentHierarchyFromCache_cacheHitMalformedJsonThrows() {
        when(serverProperties.qListFromCacheEnabled()).thenReturn(true);
        when(redisCacheMgr.getCache(anyString())).thenReturn("not-json");

        assertThrows(RuntimeException.class, () -> service.readAssessmentHierarchyFromCache("assess1", false, "token"));
    }

    // ---------- readUserSubmittedAssessmentRecords ----------

    @Test
    void readUserSubmittedAssessmentRecords_delegatesToCassandra() {
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(new HashMap<>());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(records);

        List<Map<String, Object>> result = service.readUserSubmittedAssessmentRecords("user1", "assess1");

        assertEquals(1, result.size());
    }

    // ---------- readQListfromCache / qListFromCache ----------

    @Test
    void readQListfromCache_cacheEnabledNotEditMode_cacheHit() throws Exception {
        when(serverProperties.qListFromCacheEnabled()).thenReturn(true);
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", new HashMap<>());
        when(redisCacheMgr.getCache(anyString())).thenReturn(realMapper.writeValueAsString(questionMap));

        Map<String, Object> result = service.readQListfromCache(Arrays.asList("q1"), "assess1", false, "token");

        assertTrue(result.containsKey("q1"));
    }

    @Test
    void readQListfromCache_editMode_delegatesToAssessService() throws Exception {
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(buildQuestionListApiResponse(Constants.OK, Arrays.asList(q1)));

        Map<String, Object> result = service.readQListfromCache(Arrays.asList("q1"), "assess1", true, "token");

        assertTrue(result.containsKey("q1"));
    }

    @Test
    void qListFromCache_cacheMissEmptyAssessmentDataReturnsEmptyMap() {
        when(redisCacheMgr.getCache(anyString())).thenReturn("");
        when(serverProperties.qListFromCacheEnabled()).thenReturn(false);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());

        Map<String, Object> result = null;
        try {
            result = service.qListFromCache("assess1", false, "token");
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        assertTrue(result.isEmpty());
    }

    @Test
    void qListFromCache_cacheMissWithChildrenBuildsQuestionMap() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn("");
        when(serverProperties.qListFromCacheEnabled()).thenReturn(false);

        Map<String, Object> hierarchy = new HashMap<>();
        List<Map<String, Object>> children = new ArrayList<>();
        Map<String, Object> child = new HashMap<>();
        child.put(Constants.IDENTIFIER, "q1");
        child.put(Constants.OBJECT_TYPE, "Question");
        children.add(child);
        hierarchy.put(Constants.CHILDREN, children);

        List<Map<String, Object>> hierarchyList = new ArrayList<>();
        Map<String, Object> entry = new HashMap<>();
        entry.put(Constants.HIERARCHY, realMapper.writeValueAsString(hierarchy));
        hierarchyList.add(entry);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(hierarchyList);

        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(buildQuestionListApiResponse(Constants.OK, Arrays.asList(q1)));

        Map<String, Object> result = service.qListFromCache("assess1", false, "token");

        assertTrue(result.containsKey("q1"));
        verify(redisCacheMgr, org.mockito.Mockito.times(2)).putCache(anyString(), anyMap(), anyInt());
    }

    // ---------- fetchWheebox ----------

    @Test
    void fetchWheebox_cacheMissReturnsEmptyMap() {
        when(redisCacheMgr.getContentFromCache(anyString())).thenReturn(null);

        Map<String, Object> result = service.fetchWheebox("user1");

        assertTrue(result.isEmpty());
    }

    @Test
    void fetchWheebox_cacheHitReturnsParsedMap() throws Exception {
        Map<String, Object> wheeboxData = new HashMap<>();
        wheeboxData.put("score", 10);
        when(redisCacheMgr.getContentFromCache(anyString())).thenReturn(realMapper.writeValueAsString(wheeboxData));

        Map<String, Object> result = service.fetchWheebox("user1");

        assertEquals(10, result.get("score"));
    }

    @Test
    void fetchWheebox_malformedJsonThrows() {
        when(redisCacheMgr.getContentFromCache(anyString())).thenReturn("not-json");

        assertThrows(RuntimeException.class, () -> service.fetchWheebox("user1"));
    }

    // ---------- validateContextLocking ----------

    @Test
    void validateContextLocking_nonFinalProgramAssessmentReturnsEmpty() {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.CONTEXT_CATEGORY_TAG, "Other");
        SBApiResponse response = new SBApiResponse();

        String result = service.validateContextLocking(detail, "ctx1", response, "user1");

        assertEquals("", result);
    }

    @Test
    void validateContextLocking_blankParentContextIdReturnsError() {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.CONTEXT_CATEGORY_TAG, Constants.FINAL_PROGRAM_ASSESSMENT);
        SBApiResponse response = new SBApiResponse();

        String result = service.validateContextLocking(detail, "", response, "user1");

        assertFalse(result.isEmpty());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void validateContextLocking_contentNotFoundReturnsError() {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.CONTEXT_CATEGORY_TAG, Constants.FINAL_PROGRAM_ASSESSMENT);
        SBApiResponse response = new SBApiResponse();
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(null);

        String result = service.validateContextLocking(detail, "ctx1", response, "user1");

        assertFalse(result.isEmpty());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void validateContextLocking_unsupportedLockingTypeReturnsError() {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.CONTEXT_CATEGORY_TAG, Constants.FINAL_PROGRAM_ASSESSMENT);
        SBApiResponse response = new SBApiResponse();
        Map<String, Object> contentDetails = new HashMap<>();
        contentDetails.put(Constants.CONTEXT_LOCKING_TYPE, "SomeOtherType");
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(contentDetails);

        String result = service.validateContextLocking(detail, "ctx1", response, "user1");

        assertFalse(result.isEmpty());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void validateContextLocking_courseNotCompletedReturnsError() {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.CONTEXT_CATEGORY_TAG, Constants.FINAL_PROGRAM_ASSESSMENT);
        SBApiResponse response = new SBApiResponse();
        Map<String, Object> contentDetails = new HashMap<>();
        contentDetails.put(Constants.CONTEXT_LOCKING_TYPE, Constants.COURSE_ASSESSMENT_ONLY);
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(contentDetails);
        Set<String> courseIds = new java.util.HashSet<>(Arrays.asList("course1"));
        when(contentService.readChildCoursesFromCache(anyString())).thenReturn(courseIds);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        String result = service.validateContextLocking(detail, "ctx1", response, "user1");

        assertFalse(result.isEmpty());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void validateContextLocking_allCoursesCompletedReturnsEmpty() {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.CONTEXT_CATEGORY_TAG, Constants.FINAL_PROGRAM_ASSESSMENT);
        SBApiResponse response = new SBApiResponse();
        Map<String, Object> contentDetails = new HashMap<>();
        contentDetails.put(Constants.CONTEXT_LOCKING_TYPE, Constants.COURSE_ASSESSMENT_ONLY);
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(contentDetails);
        Set<String> courseIds = new java.util.HashSet<>(Arrays.asList("course1"));
        when(contentService.readChildCoursesFromCache(anyString())).thenReturn(courseIds);

        List<Map<String, Object>> enrolments = new ArrayList<>();
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.COURSE_ID, "course1");
        enrolment.put(Constants.STATUS, Constants.ASSESSMENT_STATUS_COMPLETED);
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(enrolments);

        String result = service.validateContextLocking(detail, "ctx1", response, "user1");

        assertEquals("", result);
    }

    // ---------- readAssessmentRecord ----------

    @Test
    void readAssessmentRecord_success() {
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.LANGUAGE, Arrays.asList("en", "fr"));
        Map<String, Object> resultWrapper = new HashMap<>();
        resultWrapper.put(Constants.CONTENT, content);
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESULT, resultWrapper);
        when(outboundRequestHandlerService.fetchResultUsingGet(anyString(), anyMap())).thenReturn(response);

        String result = service.readAssessmentRecord("assess1", Arrays.asList(Constants.LANGUAGE));

        assertEquals("en", result);
    }

    @Test
    void readAssessmentRecord_emptyResponseReturnsEmptyString() {
        when(outboundRequestHandlerService.fetchResultUsingGet(anyString(), anyMap())).thenReturn(new HashMap<>());

        String result = service.readAssessmentRecord("assess1", Arrays.asList(Constants.LANGUAGE));

        assertEquals("", result);
    }

    @Test
    void readAssessmentRecord_exceptionReturnsEmptyString() {
        when(outboundRequestHandlerService.fetchResultUsingGet(anyString(), anyMap())).thenThrow(new RuntimeException("boom"));

        String result = service.readAssessmentRecord("assess1", Arrays.asList(Constants.LANGUAGE));

        assertEquals("", result);
    }

    // ---------- readContentRecord ----------

    @Test
    void readContentRecord_baseLanguageReturnsId() {
        Map<String, Object> langDetails = new LinkedHashMap<>();
        langDetails.put("isBaseLang", true);
        langDetails.put("id", "course1-en");
        Map<String, Object> languageMap = new LinkedHashMap<>();
        languageMap.put("en", langDetails);
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.LANGUAGE_MAP_V1, languageMap);
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(response);

        String result = service.readContentRecord("course1", Arrays.asList(Constants.LANGUAGE_MAP_V1));

        assertEquals("course1-en", result);
    }

    @Test
    void readContentRecord_nonBaseLanguageReturnsCourseId() {
        Map<String, Object> langDetails = new LinkedHashMap<>();
        langDetails.put("isBaseLang", false);
        Map<String, Object> languageMap = new LinkedHashMap<>();
        languageMap.put("fr", langDetails);
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.LANGUAGE_MAP_V1, languageMap);
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(response);

        String result = service.readContentRecord("course1", Arrays.asList(Constants.LANGUAGE_MAP_V1));

        assertEquals("course1", result);
    }

    @Test
    void readContentRecord_emptyResponseReturnsCourseId() {
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(new HashMap<>());

        String result = service.readContentRecord("course1", Arrays.asList(Constants.LANGUAGE_MAP_V1));

        assertEquals("course1", result);
    }

    @Test
    void readContentRecord_exceptionReturnsCourseId() {
        when(contentService.readContentFromCache(anyString(), any())).thenThrow(new RuntimeException("boom"));

        String result = service.readContentRecord("course1", Arrays.asList(Constants.LANGUAGE_MAP_V1));

        assertEquals("course1", result);
    }

    // ---------- validateQumlAssessmentV3 - additional branch coverage ----------

    @Test
    void validateQumlAssessmentV3_mtfQuestionTypeCorrectAnswer() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, null, 10, new HashMap<>(), "0%");
        Map<String, Object> sectionScheme = (Map<String, Object>) questionSetDetailsMap.get(Constants.QUESTION_SECTION_SCHEME);
        sectionScheme.put("EASY", 5);

        Map<String, Object> answerKey = buildMtfAnswerKeyQuestion("q1");
        answerKey.put(Constants.QUESTION_LEVEL, "EASY");
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", answerKey);
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildMtfUserQuestion("q1"));

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
    }

    @Test
    void validateQumlAssessmentV3_ftbQuestionTypeCorrectAnswer() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, null, 10, new HashMap<>(), "0%");
        Map<String, Object> sectionScheme = (Map<String, Object>) questionSetDetailsMap.get(Constants.QUESTION_SECTION_SCHEME);
        sectionScheme.put("EASY", 5);

        Map<String, Object> answerKey = buildFtbAnswerKeyQuestion("q1", "blue");
        answerKey.put(Constants.QUESTION_LEVEL, "EASY");
        answerKey.put(Constants.IDENTIFIER, "q1");
        Map<String, Object> editorState = (Map<String, Object>) answerKey.get(Constants.EDITOR_STATE);
        List<Map<String, Object>> options = (List<Map<String, Object>>) editorState.get(Constants.OPTIONS);
        options.get(0).put("position", "1");
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", answerKey);
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        Map<String, Object> userQ = new HashMap<>();
        userQ.put(Constants.IDENTIFIER, "q1");
        userQ.put(Constants.QUESTION_TYPE, Constants.FTB);
        Map<String, Object> userEditorState = new HashMap<>();
        List<Map<String, Object>> userOptions = new ArrayList<>();
        Map<String, Object> userOption = new HashMap<>();
        userOption.put(Constants.INDEX, "0");
        userOption.put(Constants.SELECTED_ANSWER, "blue");
        userOptions.add(userOption);
        userEditorState.put(Constants.OPTIONS, userOptions);
        userQ.put(Constants.EDITOR_STATE, userEditorState);
        userQuestionList.add(userQ);

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
    }

    @Test
    void validateQumlAssessmentV3_optionWeightageSuccess() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.OPTION_WEIGHTAGE, 0, 10, null, null);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildOptionWeightageAnswerKeyQuestion("q1", "0", 5));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildOptionWeightageUserQuestion("q1", "0"));

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(5.0, result.get(Constants.SECTION_MARKS));
        assertEquals(Constants.PASS, result.get(Constants.SECTION_RESULT));
    }

    // ---------- readAssessmentRecord - additional branch coverage ----------

    @Test
    void readAssessmentRecord_contentNotAMapReturnsEmptyString() {
        Map<String, Object> resultWrapper = new HashMap<>();
        resultWrapper.put(Constants.CONTENT, "not-a-map");
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESULT, resultWrapper);
        when(outboundRequestHandlerService.fetchResultUsingGet(anyString(), anyMap())).thenReturn(response);

        String result = service.readAssessmentRecord("assess1", Arrays.asList(Constants.LANGUAGE));

        assertEquals("", result);
    }

    @Test
    void readAssessmentRecord_languageNotAListReturnsEmptyString() {
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.LANGUAGE, "en");
        Map<String, Object> resultWrapper = new HashMap<>();
        resultWrapper.put(Constants.CONTENT, content);
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESULT, resultWrapper);
        when(outboundRequestHandlerService.fetchResultUsingGet(anyString(), anyMap())).thenReturn(response);

        String result = service.readAssessmentRecord("assess1", Arrays.asList(Constants.LANGUAGE));

        assertEquals("", result);
    }

    // ---------- readContentRecord - additional branch coverage ----------

    @Test
    void readContentRecord_languageMapNotAMapLogsErrorAndReturnsNull() {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.LANGUAGE_MAP_V1, "not-a-map");
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(response);

        String result = service.readContentRecord("course1", Arrays.asList(Constants.LANGUAGE_MAP_V1));

        assertEquals("course1", result);
    }

    // ---------- filterQuestionMapDetailV2 - additional branch coverage ----------

    @Test
    void filterQuestionMapDetailV2_includesRhsChoicesForMtf() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.PRIMARY_CATEGORY, Constants.MTF_QUESTION);
        questionMapResponse.put(Constants.RHS_CHOICES, new ArrayList<>(Arrays.asList("a", "b")));

        Map<String, Object> result = service.filterQuestionMapDetailV2(questionMapResponse, "Course Assessment");

        assertTrue(result.containsKey(Constants.RHS_CHOICES));
    }

    // ---------- filterQuestionMapDetail - additional branch coverage ----------

    @Test
    void filterQuestionMapDetail_ftbQuestionExcludesChoices() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.PRIMARY_CATEGORY, Constants.FTB_QUESTION);
        Map<String, Object> choices = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(new HashMap<>());
        choices.put(Constants.OPTIONS, options);
        questionMapResponse.put(Constants.CHOICES, choices);

        Map<String, Object> result = service.filterQuestionMapDetail(questionMapResponse, "Course Assessment");

        assertFalse(result.containsKey(Constants.CHOICES));
    }

    // ---------- shuffleOptions ----------

    @Test
    void shuffleOptions_returnsSameSizeNewList() {
        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> option = new HashMap<>();
        option.put(Constants.IDENTIFIER, "opt1");
        options.add(option);

        List<Map<String, Object>> result = AssessmentUtilServiceV2Impl.shuffleOptions(options);

        assertEquals(1, result.size());
        assertNotNull(result.get(0).get(Constants.IDENTIFIER));
    }

    // ---------- validateQumlAssessmentV2 - additional branch coverage ----------

    @Test
    void validateQumlAssessmentV2_blankAnswerIncrementsBlankCount() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, 40, 10, new HashMap<>(), "0%");

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserQuestionNoType("q1"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
    }

    // ---------- validateQumlAssessmentV3 - additional branch coverage ----------

    @Test
    void validateQumlAssessmentV3_blankAnswerIncrementsBlankCount() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, 40, 10, new HashMap<>(), "0%");

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserQuestionNoType("q1"));

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
    }

    @Test
    void validateQumlAssessmentV3_legacyAnswerKeyWithoutQuestionTypeMatchesCorrectOption() {
        Map<String, Object> sectionScheme = new HashMap<>();
        sectionScheme.put("EASY", 5);
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, null, 10, sectionScheme, "0%");

        Map<String, Object> legacyQuestion = buildLegacyAnswerKeyQuestion("q1", "0");
        legacyQuestion.put(Constants.QUESTION_LEVEL, "EASY");
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", legacyQuestion);
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "0"));

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
    }

    // ---------- validateContextLocking / isAllCourseCompleted - additional branch coverage ----------

    @Test
    void validateContextLocking_noChildCoursesReturnsError() {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.CONTEXT_CATEGORY_TAG, Constants.FINAL_PROGRAM_ASSESSMENT);
        SBApiResponse response = new SBApiResponse();
        Map<String, Object> contentDetails = new HashMap<>();
        contentDetails.put(Constants.CONTEXT_LOCKING_TYPE, Constants.COURSE_ASSESSMENT_ONLY);
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(contentDetails);
        when(contentService.readChildCoursesFromCache(anyString())).thenReturn(new java.util.HashSet<>());

        String result = service.validateContextLocking(detail, "ctx1", response, "user1");

        assertFalse(result.isEmpty());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void validateContextLocking_partialEnrolmentCountReturnsError() {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.CONTEXT_CATEGORY_TAG, Constants.FINAL_PROGRAM_ASSESSMENT);
        SBApiResponse response = new SBApiResponse();
        Map<String, Object> contentDetails = new HashMap<>();
        contentDetails.put(Constants.CONTEXT_LOCKING_TYPE, Constants.COURSE_ASSESSMENT_ONLY);
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(contentDetails);
        Set<String> courseIds = new java.util.HashSet<>(Arrays.asList("course1", "course2"));
        when(contentService.readChildCoursesFromCache(anyString())).thenReturn(courseIds);

        List<Map<String, Object>> enrolments = new ArrayList<>();
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.COURSE_ID, "course1");
        enrolment.put(Constants.STATUS, Constants.ASSESSMENT_STATUS_COMPLETED);
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(enrolments);

        String result = service.validateContextLocking(detail, "ctx1", response, "user1");

        assertFalse(result.isEmpty());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------- validateQumlAssessment (V1) - additional branch coverage ----------

    @Test
    void validateQumlAssessment_unknownQuestionTypeDefaultsToBlank() {
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");

        Map<String, Object> unknownTypeQuestion = new HashMap<>();
        unknownTypeQuestion.put(Constants.IDENTIFIER, "q1");
        unknownTypeQuestion.put(Constants.QUESTION_TYPE, "essay");
        Map<String, Object> editorState = new HashMap<>();
        editorState.put(Constants.OPTIONS, new ArrayList<>());
        unknownTypeQuestion.put(Constants.EDITOR_STATE, editorState);

        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(unknownTypeQuestion);

        Map<String, Object> result = service.validateQumlAssessment(originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
        assertEquals(0, result.get(Constants.CORRECT));
    }

    @Test
    void validateQumlAssessment_emptyInputsZeroTotal() {
        Map<String, Object> result = service.validateQumlAssessment(new ArrayList<>(), new ArrayList<>(), new HashMap<>());

        assertEquals(0.0, result.get(Constants.RESULT));
        assertEquals(0, result.get(Constants.TOTAL));
    }

    @Test
    void getQumlAnswers_ftbIncorrectOptionNotIncludedInAnswerKey() {
        Map<String, Object> answerKey = new HashMap<>();
        answerKey.put(Constants.IDENTIFIER, "q1");
        answerKey.put(Constants.QUESTION_TYPE, Constants.FTB);
        Map<String, Object> editorState = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> correctOption = new HashMap<>();
        correctOption.put(Constants.ANSWER, true);
        Map<String, Object> correctValueObj = new HashMap<>();
        correctValueObj.put(Constants.BODY, "blue");
        correctOption.put(Constants.VALUE, correctValueObj);
        options.add(correctOption);
        Map<String, Object> incorrectOption = new HashMap<>();
        incorrectOption.put(Constants.ANSWER, false);
        Map<String, Object> incorrectValueObj = new HashMap<>();
        incorrectValueObj.put(Constants.BODY, "red");
        incorrectOption.put(Constants.VALUE, incorrectValueObj);
        options.add(incorrectOption);
        editorState.put(Constants.OPTIONS, options);
        answerKey.put(Constants.EDITOR_STATE, editorState);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", answerKey);
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildFtbUserQuestion("q1", "blue"));

        Map<String, Object> result = service.validateQumlAssessment(originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
    }

    @Test
    void getQumlAnswers_legacyIncorrectOptionNotIncludedInAnswerKey() {
        Map<String, Object> answerKey = new HashMap<>();
        answerKey.put(Constants.IDENTIFIER, "q1");
        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> correctOpt = new HashMap<>();
        correctOpt.put(Constants.IS_CORRECT, true);
        correctOpt.put(Constants.OPTION_ID, "0");
        options.add(correctOpt);
        Map<String, Object> incorrectOpt = new HashMap<>();
        incorrectOpt.put(Constants.IS_CORRECT, false);
        incorrectOpt.put(Constants.OPTION_ID, "1");
        options.add(incorrectOpt);
        answerKey.put(Constants.OPTIONS, options);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", answerKey);
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "0"));

        Map<String, Object> result = service.validateQumlAssessment(originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
    }

    // ---------- filterQuestionMapDetail - additional branch coverage ----------

    @Test
    void filterQuestionMapDetail_editorStateNotPracticeCategoryExcluded() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.EDITOR_STATE, new HashMap<>());

        Map<String, Object> result = service.filterQuestionMapDetail(questionMapResponse, "Course Assessment");

        assertFalse(result.containsKey(Constants.EDITOR_STATE));
    }

    @Test
    void filterQuestionMapDetail_choicesWithoutPrimaryCategoryExcluded() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        Map<String, Object> choices = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(new HashMap<>());
        choices.put(Constants.OPTIONS, options);
        questionMapResponse.put(Constants.CHOICES, choices);

        Map<String, Object> result = service.filterQuestionMapDetail(questionMapResponse, "Course Assessment");

        assertFalse(result.containsKey(Constants.CHOICES));
    }

    @Test
    void filterQuestionMapDetail_choicesWithoutOptionsKeyAddsEmptyChoices() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.PRIMARY_CATEGORY, "MCQ");
        Map<String, Object> choices = new HashMap<>();
        questionMapResponse.put(Constants.CHOICES, choices);

        Map<String, Object> result = service.filterQuestionMapDetail(questionMapResponse, "Course Assessment");

        assertTrue(result.containsKey(Constants.CHOICES));
        Map<String, Object> updatedChoices = (Map<String, Object>) result.get(Constants.CHOICES);
        assertTrue(updatedChoices.isEmpty());
    }

    @Test
    void filterQuestionMapDetail_rhsChoicesNotMtfCategoryExcluded() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.PRIMARY_CATEGORY, "MCQ");
        questionMapResponse.put(Constants.RHS_CHOICES, new ArrayList<>(Arrays.asList("a", "b")));

        Map<String, Object> result = service.filterQuestionMapDetail(questionMapResponse, "Course Assessment");

        assertFalse(result.containsKey(Constants.RHS_CHOICES));
    }

    // ---------- filterQuestionMapDetailV2 - additional branch coverage ----------

    @Test
    void filterQuestionMapDetailV2_practiceSetIncludesEditorState() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.EDITOR_STATE, new HashMap<>());

        Map<String, Object> result = service.filterQuestionMapDetailV2(questionMapResponse, Constants.PRACTICE_QUESTION_SET);

        assertTrue(result.containsKey(Constants.EDITOR_STATE));
    }

    @Test
    void filterQuestionMapDetailV2_editorStateNotPracticeCategoryExcluded() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.EDITOR_STATE, new HashMap<>());

        Map<String, Object> result = service.filterQuestionMapDetailV2(questionMapResponse, "Course Assessment");

        assertFalse(result.containsKey(Constants.EDITOR_STATE));
    }

    @Test
    void filterQuestionMapDetailV2_choicesWithoutPrimaryCategoryExcluded() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        Map<String, Object> choices = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(new HashMap<>());
        choices.put(Constants.OPTIONS, options);
        questionMapResponse.put(Constants.CHOICES, choices);

        Map<String, Object> result = service.filterQuestionMapDetailV2(questionMapResponse, "Course Assessment");

        assertFalse(result.containsKey(Constants.CHOICES));
    }

    @Test
    void filterQuestionMapDetailV2_choicesWithoutOptionsKeyAddsEmptyChoices() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.PRIMARY_CATEGORY, "MCQ");
        Map<String, Object> choices = new HashMap<>();
        questionMapResponse.put(Constants.CHOICES, choices);

        Map<String, Object> result = service.filterQuestionMapDetailV2(questionMapResponse, "Course Assessment");

        assertTrue(result.containsKey(Constants.CHOICES));
        Map<String, Object> updatedChoices = (Map<String, Object>) result.get(Constants.CHOICES);
        assertTrue(updatedChoices.isEmpty());
    }

    @Test
    void filterQuestionMapDetailV2_rhsChoicesNotMtfCategoryExcluded() {
        Map<String, Object> questionMapResponse = new HashMap<>();
        questionMapResponse.put(Constants.IDENTIFIER, "q1");
        questionMapResponse.put(Constants.PRIMARY_CATEGORY, "MCQ");
        questionMapResponse.put(Constants.RHS_CHOICES, new ArrayList<>(Arrays.asList("a", "b")));

        Map<String, Object> result = service.filterQuestionMapDetailV2(questionMapResponse, "Course Assessment");

        assertFalse(result.containsKey(Constants.RHS_CHOICES));
    }

    // ---------- readQuestionDetails - additional branch coverage ----------

    @Test
    void readQuestionDetails_emptyResponseNotAddedToList() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());

        List<Map<String, Object>> result = service.readQuestionDetails(Arrays.asList("q1"));

        assertTrue(result.isEmpty());
    }

    // ---------- fetchHierarchyFromAssessServc - additional branch coverage ----------

    @Test
    void fetchHierarchyFromAssessServc_emptyResponseThrowsNullPointerException() {
        doThrow(new RuntimeException("boom")).when(outboundRequestHandlerService).fetchUsingGetWithHeaders(anyString(), anyMap());

        assertThrows(NullPointerException.class, () -> service.fetchHierarchyFromAssessServc("assess1", "token"));
    }

    // ---------- readAssessmentHierarchyFromCache - additional branch coverage ----------

    @Test
    void readAssessmentHierarchyFromCache_blankHierarchyStringReturnsEmptyMap() {
        when(serverProperties.qListFromCacheEnabled()).thenReturn(false);
        List<Map<String, Object>> hierarchyList = new ArrayList<>();
        Map<String, Object> entry = new HashMap<>();
        entry.put(Constants.HIERARCHY, "");
        hierarchyList.add(entry);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(hierarchyList);

        Map<String, Object> result = service.readAssessmentHierarchyFromCache("assess1", false, "token");

        assertTrue(result.isEmpty());
    }

    @Test
    void readAssessmentHierarchyFromCache_malformedHierarchyJsonCaughtReturnsEmptyMap() {
        when(serverProperties.qListFromCacheEnabled()).thenReturn(false);
        List<Map<String, Object>> hierarchyList = new ArrayList<>();
        Map<String, Object> entry = new HashMap<>();
        entry.put(Constants.HIERARCHY, "not-json");
        hierarchyList.add(entry);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(hierarchyList);

        Map<String, Object> result = service.readAssessmentHierarchyFromCache("assess1", false, "token");

        assertTrue(result.isEmpty());
    }

    // ---------- readQListfromCache / qListFrmAssessService / qListFromCache - additional branch coverage ----------

    @Test
    void readQListfromCache_cacheEnabledButEditModeDelegatesToAssessService() throws Exception {
        when(serverProperties.qListFromCacheEnabled()).thenReturn(true);
        Map<String, Object> q1 = new HashMap<>();
        q1.put(Constants.IDENTIFIER, "q1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(buildQuestionListApiResponse(Constants.OK, Arrays.asList(q1)));

        Map<String, Object> result = service.readQListfromCache(Arrays.asList("q1"), "assess1", true, "token");

        assertTrue(result.containsKey("q1"));
    }

    @Test
    void readQListfromCache_editModeOutboundFailureReturnsEmptyMap() throws Exception {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("boom"));

        Map<String, Object> result = service.readQListfromCache(Arrays.asList("q1"), "assess1", true, "token");

        assertTrue(result.isEmpty());
    }

    @Test
    void qListFromCache_emptyChildrenReturnsEmptyMap() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn("");
        when(serverProperties.qListFromCacheEnabled()).thenReturn(false);

        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.CHILDREN, new ArrayList<>());
        List<Map<String, Object>> hierarchyList = new ArrayList<>();
        Map<String, Object> entry = new HashMap<>();
        entry.put(Constants.HIERARCHY, realMapper.writeValueAsString(hierarchy));
        hierarchyList.add(entry);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(hierarchyList);

        Map<String, Object> result = service.qListFromCache("assess1", false, "token");

        assertTrue(result.isEmpty());
    }

    @Test
    void qListFromCache_nestedQuestionSetWithNoLeafQuestionsReturnsEmptyMap() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn("");
        when(serverProperties.qListFromCacheEnabled()).thenReturn(false);

        Map<String, Object> nestedSet = new HashMap<>();
        nestedSet.put(Constants.OBJECT_TYPE, Constants.QUESTION_SET);
        nestedSet.put(Constants.CHILDREN, new ArrayList<>());

        Map<String, Object> hierarchy = new HashMap<>();
        List<Map<String, Object>> children = new ArrayList<>();
        children.add(nestedSet);
        hierarchy.put(Constants.CHILDREN, children);

        List<Map<String, Object>> hierarchyList = new ArrayList<>();
        Map<String, Object> entry = new HashMap<>();
        entry.put(Constants.HIERARCHY, realMapper.writeValueAsString(hierarchy));
        hierarchyList.add(entry);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(hierarchyList);

        Map<String, Object> result = service.qListFromCache("assess1", false, "token");

        assertTrue(result.isEmpty());
    }

    @Test
    void qListFromCache_emptyQuestionMapAfterBuildSkipsExtraPutCache() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn("");
        when(serverProperties.qListFromCacheEnabled()).thenReturn(false);

        Map<String, Object> hierarchy = new HashMap<>();
        List<Map<String, Object>> children = new ArrayList<>();
        Map<String, Object> child = new HashMap<>();
        child.put(Constants.IDENTIFIER, "q1");
        child.put(Constants.OBJECT_TYPE, "Question");
        children.add(child);
        hierarchy.put(Constants.CHILDREN, children);

        List<Map<String, Object>> hierarchyList = new ArrayList<>();
        Map<String, Object> entry = new HashMap<>();
        entry.put(Constants.HIERARCHY, realMapper.writeValueAsString(hierarchy));
        hierarchyList.add(entry);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(hierarchyList);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());

        Map<String, Object> result = service.qListFromCache("assess1", false, "token");

        assertTrue(result.isEmpty());
        verify(redisCacheMgr, org.mockito.Mockito.times(1)).putCache(anyString(), anyMap(), anyInt());
    }

    // ---------- validateQumlAssessmentV2 - additional branch coverage ----------

    @Test
    void validateQumlAssessmentV2_unknownAssessmentTypeSkipsWeightageLogic() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                "UNKNOWN_TYPE", null, 10, null, null);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "idx1"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
        assertEquals(0, result.get(Constants.CORRECT));
        assertEquals(0.0, result.get(Constants.SECTION_MARKS));
        assertEquals(Constants.FAIL, result.get(Constants.SECTION_RESULT));
        assertFalse(result.containsKey(Constants.RESULT));
    }

    @Test
    void validateQumlAssessmentV2_optionWeightagePartialMatchOnlyMatchingWeightApplied() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.OPTION_WEIGHTAGE, 0, 10, null, null);

        Map<String, Object> answerKey = new HashMap<>();
        answerKey.put(Constants.IDENTIFIER, "q1");
        answerKey.put(Constants.QUESTION_TYPE, Constants.MCQ_MCA_W);
        Map<String, Object> editorState = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(buildMcqOption("0", "0", 5));
        options.add(buildMcqOption("1", "1", 9));
        editorState.put(Constants.OPTIONS, options);
        answerKey.put(Constants.EDITOR_STATE, editorState);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", answerKey);
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildOptionWeightageUserQuestion("q1", "0"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(5.0, result.get(Constants.SECTION_MARKS));
    }

    @Test
    void validateQumlAssessmentV2_optionWeightageAnswerKeyMissingQuestionTypeYieldsNoWeight() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.OPTION_WEIGHTAGE, 0, 10, null, null);

        Map<String, Object> answerKey = new HashMap<>();
        answerKey.put(Constants.IDENTIFIER, "q1");
        answerKey.put(Constants.OPTIONS, new ArrayList<>());

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", answerKey);
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildOptionWeightageUserQuestion("q1", "0"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(0.0, result.get(Constants.SECTION_MARKS));
    }

    @Test
    void validateQumlAssessmentV2_optionWeightageAnswerKeyUnhandledTypeYieldsNoWeight() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.OPTION_WEIGHTAGE, 0, 10, null, null);

        Map<String, Object> answerKey = new HashMap<>();
        answerKey.put(Constants.IDENTIFIER, "q1");
        answerKey.put(Constants.QUESTION_TYPE, Constants.MTF);
        Map<String, Object> editorState = new HashMap<>();
        editorState.put(Constants.OPTIONS, new ArrayList<>());
        answerKey.put(Constants.EDITOR_STATE, editorState);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", answerKey);
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildOptionWeightageUserQuestion("q1", "0"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(0.0, result.get(Constants.SECTION_MARKS));
    }

    @Test
    void validateQumlAssessmentV2_mtfQuestionTypeCorrectAnswer() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, null, 10, new HashMap<>(), "0%");
        Map<String, Object> sectionScheme = (Map<String, Object>) questionSetDetailsMap.get(Constants.QUESTION_SECTION_SCHEME);
        sectionScheme.put("EASY", 5);

        Map<String, Object> answerKey = buildMtfAnswerKeyQuestion("q1");
        answerKey.put(Constants.QUESTION_LEVEL, "EASY");
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", answerKey);
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildMtfUserQuestion("q1"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
    }

    @Test
    void validateQumlAssessmentV2_ftbQuestionTypeCorrectAnswer() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, null, 10, new HashMap<>(), "0%");
        Map<String, Object> sectionScheme = (Map<String, Object>) questionSetDetailsMap.get(Constants.QUESTION_SECTION_SCHEME);
        sectionScheme.put("EASY", 5);

        Map<String, Object> answerKey = buildFtbAnswerKeyQuestion("q1", "blue");
        answerKey.put(Constants.QUESTION_LEVEL, "EASY");
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", answerKey);
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildFtbUserQuestion("q1", "blue"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
    }

    @Test
    void validateQumlAssessmentV2_optionWeightageMcqScaTypeAppliesWeight() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.OPTION_WEIGHTAGE, 0, 10, null, null);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildOptionWeightageAnswerKeyQuestion("q1", "0", 7));
        List<String> originalQuestionList = Arrays.asList("q1");

        Map<String, Object> userQ = new HashMap<>();
        userQ.put(Constants.IDENTIFIER, "q1");
        userQ.put(Constants.QUESTION_TYPE, Constants.MCQ_SCA);
        Map<String, Object> userEditorState = new HashMap<>();
        List<Map<String, Object>> userOptions = new ArrayList<>();
        Map<String, Object> userOption = new HashMap<>();
        userOption.put(Constants.INDEX, "0");
        userOptions.add(userOption);
        userEditorState.put(Constants.OPTIONS, userOptions);
        userQ.put(Constants.EDITOR_STATE, userEditorState);
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(userQ);

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(7.0, result.get(Constants.SECTION_MARKS));
    }

    @Test
    void validateQumlAssessmentV2_mcqMcaWWithQuestionWeightageTypeSkipsMarking() {
        Map<String, Object> sectionScheme = new HashMap<>();
        sectionScheme.put("EASY", 5);
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, 40, 10, sectionScheme, "0%");

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildOptionWeightageAnswerKeyQuestion("q1", "0", 5));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildOptionWeightageUserQuestion("q1", "0"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
    }

    @Test
    void validateQumlAssessmentV2_incorrectAnswerZeroNegativeMarkingNoDeduction() {
        Map<String, Object> sectionScheme = new HashMap<>();
        sectionScheme.put("EASY", 10);
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, 40, 10, sectionScheme, "0%");

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "other"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.INCORRECT));
        assertEquals(0.0, result.get(Constants.SECTION_MARKS));
    }

    @Test
    void validateQumlAssessmentV2_skippedQuestionIncrementsBlank() {
        Map<String, Object> sectionScheme = new HashMap<>();
        sectionScheme.put("EASY", 5);
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, 40, 10, sectionScheme, "0%");

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        questionMap.put("q2", buildAnswerKeyMcqQuestion("q2", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1", "q2");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "idx1"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
        assertEquals(1, result.get(Constants.BLANK));
    }

    @Test
    void validateQumlAssessmentV2_belowMinimumPassPercentageFails() {
        Map<String, Object> sectionScheme = new HashMap<>();
        sectionScheme.put("EASY", 1);
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, 80, 100, sectionScheme, "0%");

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "idx1"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1.0, result.get(Constants.SECTION_MARKS));
        assertEquals(Constants.FAIL, result.get(Constants.SECTION_RESULT));
    }

    @Test
    void validateQumlAssessmentV2_optionWeightageBlankQuestionNonZeroTotal() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.OPTION_WEIGHTAGE, 0, 10, null, null);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildOptionWeightageAnswerKeyQuestion("q1", "0", 5));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserQuestionNoType("q1"));

        Map<String, Object> result = service.validateQumlAssessmentV2(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
        assertEquals(1, result.get(Constants.TOTAL));
    }

    // ---------- validateQumlAssessmentV3 - additional branch coverage ----------

    @Test
    void validateQumlAssessmentV3_unknownAssessmentTypeSkipsWeightageLogic() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                "UNKNOWN_TYPE", null, 10, null, null);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "idx1"));

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
        assertEquals(0, result.get(Constants.CORRECT));
        assertEquals(Constants.FAIL, result.get(Constants.SECTION_RESULT));
        assertFalse(result.containsKey(Constants.RESULT));
    }

    @Test
    void validateQumlAssessmentV3_incorrectAnswerWithNegativeMarking() {
        Map<String, Object> sectionScheme = new HashMap<>();
        sectionScheme.put("EASY", 10);
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, 40, 10, sectionScheme, "25%");

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildAnswerKeyMcqQuestion("q1", "idx1", "EASY"));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "other"));

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.INCORRECT));
        assertEquals(-2.5, result.get(Constants.SECTION_MARKS));
        assertEquals(Constants.FAIL, result.get(Constants.SECTION_RESULT));
    }

    @Test
    void getQumlAnswersV2_ftbIncorrectOptionNotIncludedInAnswerKey() {
        Map<String, Object> answerKey = new HashMap<>();
        answerKey.put(Constants.IDENTIFIER, "q1");
        answerKey.put(Constants.QUESTION_TYPE, Constants.FTB);
        answerKey.put(Constants.QUESTION_LEVEL, "EASY");
        Map<String, Object> editorState = new HashMap<>();
        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> correctOption = new HashMap<>();
        correctOption.put(Constants.ANSWER, true);
        correctOption.put("position", "1");
        Map<String, Object> correctValueObj = new HashMap<>();
        correctValueObj.put(Constants.BODY, "blue");
        correctOption.put(Constants.VALUE, correctValueObj);
        options.add(correctOption);
        Map<String, Object> incorrectOption = new HashMap<>();
        incorrectOption.put(Constants.ANSWER, false);
        incorrectOption.put("position", "2");
        Map<String, Object> incorrectValueObj = new HashMap<>();
        incorrectValueObj.put(Constants.BODY, "red");
        incorrectOption.put(Constants.VALUE, incorrectValueObj);
        options.add(incorrectOption);
        editorState.put(Constants.OPTIONS, options);
        answerKey.put(Constants.EDITOR_STATE, editorState);

        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, null, 10, new HashMap<>(), "0%");
        Map<String, Object> sectionScheme = (Map<String, Object>) questionSetDetailsMap.get(Constants.QUESTION_SECTION_SCHEME);
        sectionScheme.put("EASY", 5);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", answerKey);
        List<String> originalQuestionList = Arrays.asList("q1");

        Map<String, Object> userQ = new HashMap<>();
        userQ.put(Constants.IDENTIFIER, "q1");
        userQ.put(Constants.QUESTION_TYPE, Constants.FTB);
        Map<String, Object> userEditorState = new HashMap<>();
        List<Map<String, Object>> userOptions = new ArrayList<>();
        Map<String, Object> userOption = new HashMap<>();
        userOption.put(Constants.INDEX, "0");
        userOption.put(Constants.SELECTED_ANSWER, "blue");
        userOptions.add(userOption);
        userEditorState.put(Constants.OPTIONS, userOptions);
        userQ.put(Constants.EDITOR_STATE, userEditorState);
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(userQ);

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
    }

    @Test
    void getQumlAnswersV2_legacyIncorrectOptionNotIncludedInAnswerKey() {
        Map<String, Object> answerKey = new HashMap<>();
        answerKey.put(Constants.IDENTIFIER, "q1");
        answerKey.put(Constants.QUESTION_LEVEL, "EASY");
        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> correctOpt = new HashMap<>();
        correctOpt.put(Constants.IS_CORRECT, true);
        correctOpt.put(Constants.OPTION_ID, "0");
        options.add(correctOpt);
        Map<String, Object> incorrectOpt = new HashMap<>();
        incorrectOpt.put(Constants.IS_CORRECT, false);
        incorrectOpt.put(Constants.OPTION_ID, "1");
        options.add(incorrectOpt);
        answerKey.put(Constants.OPTIONS, options);

        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, null, 10, new HashMap<>(), "0%");
        Map<String, Object> sectionScheme = (Map<String, Object>) questionSetDetailsMap.get(Constants.QUESTION_SECTION_SCHEME);
        sectionScheme.put("EASY", 5);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", answerKey);
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildUserMcqQuestion("q1", "0"));

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.CORRECT));
    }

    @Test
    void validateQumlAssessmentV3_optionWeightageMcqScaTypeAppliesWeight() {
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.OPTION_WEIGHTAGE, 0, 10, null, null);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildOptionWeightageAnswerKeyQuestion("q1", "0", 7));
        List<String> originalQuestionList = Arrays.asList("q1");

        Map<String, Object> userQ = new HashMap<>();
        userQ.put(Constants.IDENTIFIER, "q1");
        userQ.put(Constants.QUESTION_TYPE, Constants.MCQ_SCA);
        Map<String, Object> userEditorState = new HashMap<>();
        List<Map<String, Object>> userOptions = new ArrayList<>();
        Map<String, Object> userOption = new HashMap<>();
        userOption.put(Constants.INDEX, "0");
        userOptions.add(userOption);
        userEditorState.put(Constants.OPTIONS, userOptions);
        userQ.put(Constants.EDITOR_STATE, userEditorState);
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(userQ);

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(7.0, result.get(Constants.SECTION_MARKS));
    }

    @Test
    void validateQumlAssessmentV3_mcqMcaWWithQuestionWeightageTypeSkipsMarking() {
        Map<String, Object> sectionScheme = new HashMap<>();
        sectionScheme.put("EASY", 5);
        Map<String, Object> questionSetDetailsMap = buildQuestionSetDetailsMap(
                Constants.QUESTION_WEIGHTAGE, 40, 10, sectionScheme, "0%");

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", buildOptionWeightageAnswerKeyQuestion("q1", "0", 5));
        List<String> originalQuestionList = Arrays.asList("q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(buildOptionWeightageUserQuestion("q1", "0"));

        Map<String, Object> result = service.validateQumlAssessmentV3(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
    }

    // ---------- validateContextLocking / isAllCourseCompleted - additional branch coverage ----------

    @Test
    void validateContextLocking_incompleteStatusWithMatchingEnrolmentCountReturnsError() {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.CONTEXT_CATEGORY_TAG, Constants.FINAL_PROGRAM_ASSESSMENT);
        SBApiResponse response = new SBApiResponse();
        Map<String, Object> contentDetails = new HashMap<>();
        contentDetails.put(Constants.CONTEXT_LOCKING_TYPE, Constants.COURSE_ASSESSMENT_ONLY);
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(contentDetails);
        Set<String> courseIds = new java.util.HashSet<>(Arrays.asList("course1", "course2"));
        when(contentService.readChildCoursesFromCache(anyString())).thenReturn(courseIds);

        List<Map<String, Object>> enrolments = new ArrayList<>();
        Map<String, Object> enrolment1 = new HashMap<>();
        enrolment1.put(Constants.COURSE_ID, "course1");
        enrolment1.put(Constants.STATUS, Constants.ASSESSMENT_STATUS_COMPLETED);
        enrolments.add(enrolment1);
        Map<String, Object> enrolment2 = new HashMap<>();
        enrolment2.put(Constants.COURSE_ID, "course2");
        enrolment2.put(Constants.STATUS, 1);
        enrolments.add(enrolment2);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(enrolments);

        String result = service.validateContextLocking(detail, "ctx1", response, "user1");

        assertFalse(result.isEmpty());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------- readAssessmentRecord - additional branch coverage ----------

    @Test
    void readAssessmentRecord_emptyResultWrapperLogsNoDataFound() {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESULT, new HashMap<>());
        when(outboundRequestHandlerService.fetchResultUsingGet(anyString(), anyMap())).thenReturn(response);

        String result = service.readAssessmentRecord("assess1", Arrays.asList(Constants.LANGUAGE));

        assertEquals("", result);
    }

    @Test
    void readAssessmentRecord_emptyLanguageListReturnsEmptyString() {
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.LANGUAGE, new ArrayList<>());
        Map<String, Object> resultWrapper = new HashMap<>();
        resultWrapper.put(Constants.CONTENT, content);
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESULT, resultWrapper);
        when(outboundRequestHandlerService.fetchResultUsingGet(anyString(), anyMap())).thenReturn(response);

        String result = service.readAssessmentRecord("assess1", Arrays.asList(Constants.LANGUAGE));

        assertEquals("", result);
    }

    // ---------- readContentRecord - additional branch coverage ----------

    @Test
    void readContentRecord_nonMapValueInLanguageMapReturnsCourseId() {
        Map<String, Object> languageMap = new LinkedHashMap<>();
        languageMap.put("en", "not-a-map-value");
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.LANGUAGE_MAP_V1, languageMap);
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(response);

        String result = service.readContentRecord("course1", Arrays.asList(Constants.LANGUAGE_MAP_V1));

        assertEquals("course1", result);
    }

    @Test
    void readContentRecord_emptyLanguageMapReturnsCourseId() {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.LANGUAGE_MAP_V1, new LinkedHashMap<>());
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(response);

        String result = service.readContentRecord("course1", Arrays.asList(Constants.LANGUAGE_MAP_V1));

        assertEquals("course1", result);
    }
}
