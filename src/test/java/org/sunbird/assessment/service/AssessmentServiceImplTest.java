package org.sunbird.assessment.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.assessment.dto.AssessmentSubmissionDTO;
import org.sunbird.assessment.model.QuestionSet;
import org.sunbird.assessment.repo.AssessmentRepository;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.exception.ApplicationLogicError;
import org.sunbird.core.exception.BadRequestException;
import org.sunbird.user.service.UserUtilityService;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

class AssessmentServiceImplTest {

    @Mock private AssessmentRepository repository;
    @Mock private ContentService contentService;
    @Mock private UserUtilityService userUtilService;
    @Mock private AssessmentUtilService assessUtilServ;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private CbExtServerProperties extServerProperties;
    @Mock private RedisCacheMgr redisCacheMgr;

    private AssessmentServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new AssessmentServiceImpl();
        setField("repository", repository);
        setField("contentService", contentService);
        setField("userUtilService", userUtilService);
        setField("assessUtilServ", assessUtilServ);
        setField("outboundRequestHandlerService", outboundRequestHandlerService);
        setField("extServerProperties", extServerProperties);
        setField("redisCacheMgr", redisCacheMgr);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = AssessmentServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private AssessmentSubmissionDTO buildSubmission(boolean isAssessment, String identifier, String title) {
        AssessmentSubmissionDTO dto = new AssessmentSubmissionDTO();
        dto.setIsAssessment(isAssessment);
        dto.setIdentifier(identifier);
        dto.setTitle(title);
        dto.setQuestions(new ArrayList<>());
        return dto;
    }

    private Map<String, Object> buildAssessUtilResult(double result, int correct, int blank, int incorrect) {
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put("result", result);
        resultMap.put("correct", correct);
        resultMap.put("blank", blank);
        resultMap.put("incorrect", incorrect);
        return resultMap;
    }

    // ---------- submitAssessment ----------

    @Test
    void submitAssessment_invalidUserThrowsBadRequestException() {
        when(userUtilService.validateUser(anyString(), anyString())).thenReturn(false);

        assertThrows(BadRequestException.class,
                () -> service.submitAssessment("rootOrg1", buildSubmission(true, "c1", "title1"), "user1"));
    }

    @Test
    void submitAssessment_isAssessmentWithParentReturnsParentContentType() throws Exception {
        when(userUtilService.validateUser(anyString(), anyString())).thenReturn(true);
        when(assessUtilServ.validateAssessment(any())).thenReturn(buildAssessUtilResult(80.0, 4, 0, 1));
        when(contentService.getParentIdentifier(anyString())).thenReturn("parent1");
        when(contentService.getContentType("parent1")).thenReturn("Course");

        Map<String, Object> result = service.submitAssessment("rootOrg1", buildSubmission(true, "c1", "title1"), "user1");

        assertEquals(80.0, result.get("result"));
        assertEquals(4, result.get("correct"));
        assertEquals(1, result.get("inCorrect"));
        assertEquals(0, result.get("blank"));
        assertEquals(5, result.get("total"));
        assertEquals(60, result.get("passPercent"));
    }

    @Test
    void submitAssessment_notAssessmentTypeUsesEmptyParentContentType() throws Exception {
        when(userUtilService.validateUser(anyString(), anyString())).thenReturn(true);
        when(assessUtilServ.validateAssessment(any())).thenReturn(buildAssessUtilResult(50.0, 2, 1, 1));
        when(contentService.getParentIdentifier(anyString())).thenReturn("parent1");

        Map<String, Object> result = service.submitAssessment("rootOrg1", buildSubmission(false, "c1", "title1"), "user1");

        assertEquals(50.0, result.get("result"));
        assertEquals(2, result.get("correct"));
    }

    @Test
    void submitAssessment_blankParentIdentifierUsesEmptyParentContentType() throws Exception {
        when(userUtilService.validateUser(anyString(), anyString())).thenReturn(true);
        when(assessUtilServ.validateAssessment(any())).thenReturn(buildAssessUtilResult(100.0, 1, 0, 0));
        when(contentService.getParentIdentifier(anyString())).thenReturn("");

        Map<String, Object> result = service.submitAssessment("rootOrg1", buildSubmission(true, "c1", "title1"), "user1");

        assertEquals(100.0, result.get("result"));
        assertEquals(1, result.get("total"));
    }

    // ---------- getAssessmentByContentUser ----------

    private Map<String, Object> dbRecord(String resultPercent, int correct, int incorrect, int notAnswered, Object ts) {
        Map<String, Object> record = new HashMap<>();
        record.put("result_percent", resultPercent);
        record.put("correct_count", correct);
        record.put("incorrect_count", incorrect);
        record.put("not_answered_count", notAnswered);
        record.put("ts_created", ts);
        return record;
    }

    @Test
    void getAssessmentByContentUser_emptyResultsSkipsPassAndMaxScoreFields() throws Exception {
        when(repository.getAssessmentbyContentUser(anyString(), anyString(), anyString())).thenReturn(new ArrayList<>());

        Map<String, Object> result = service.getAssessmentByContentUser("rootOrg1", "course1", "user1");

        assertTrue(((List<?>) result.get("pastAssessments")).isEmpty());
        assertFalse(result.containsKey("firstPassOn"));
        assertFalse(result.containsKey("maxScore"));
    }

    @Test
    void getAssessmentByContentUser_singlePassingAttemptPopulatesFirstPassAndMaxScore() throws Exception {
        List<Map<String, Object>> dbRows = new ArrayList<>();
        dbRows.add(dbRecord("75.00", 3, 1, 0, "2026-01-01"));
        when(repository.getAssessmentbyContentUser(anyString(), anyString(), anyString())).thenReturn(dbRows);

        Map<String, Object> result = service.getAssessmentByContentUser("rootOrg1", "course1", "user1");

        assertEquals(1, result.get("attemptsToPass"));
        assertEquals(new BigDecimal("75.00"), result.get("maxScore"));
        assertEquals(1, result.get("attemptsForMaxScore"));
        assertEquals("2026-01-01", result.get("firstPassOn"));
    }

    @Test
    void getAssessmentByContentUser_multipleAttemptsNoPassSkipsPassFields() throws Exception {
        List<Map<String, Object>> dbRows = new ArrayList<>();
        dbRows.add(dbRecord("30.00", 1, 3, 0, "2026-01-01"));
        dbRows.add(dbRecord("40.00", 2, 2, 0, "2026-01-02"));
        when(repository.getAssessmentbyContentUser(anyString(), anyString(), anyString())).thenReturn(dbRows);

        Map<String, Object> result = service.getAssessmentByContentUser("rootOrg1", "course1", "user1");

        assertFalse(result.containsKey("firstPassOn"));
        assertEquals(new BigDecimal("40.00"), result.get("maxScore"));
    }

    @Test
    void getAssessmentByContentUser_nullPointerWrappedInApplicationLogicError() throws Exception {
        List<Map<String, Object>> dbRows = new ArrayList<>();
        Map<String, Object> badRecord = new HashMap<>();
        // Missing "result_percent" -> map.get(...).toString() NPEs inside getAssessments().
        badRecord.put("correct_count", 1);
        dbRows.add(badRecord);
        when(repository.getAssessmentbyContentUser(anyString(), anyString(), anyString())).thenReturn(dbRows);

        assertThrows(ApplicationLogicError.class,
                () -> service.getAssessmentByContentUser("rootOrg1", "course1", "user1"));
    }

    // ---------- submitAssessmentByIframe ----------

    @Test
    void submitAssessmentByIframe_returnsNull() throws Exception { // NOSONAR - throws Exception per interface
        assertNull(service.submitAssessmentByIframe("rootOrg1", new HashMap<>()));
    }

    // ---------- getAssessmentContent ----------

    @Test
    void getAssessmentContent_cacheHitReturnsSuccessWithCachedQuestionSet() {
        String cachedQnsSet = "{\"identifier\":\"assess1\"}";
        when(redisCacheMgr.getCache(Constants.ASSESSMENT_QNS_SET + "assess1")).thenReturn(cachedQnsSet);

        Map<String, Object> result = service.getAssessmentContent("course1", "assess1");

        assertEquals(Constants.SUCCESSFUL, result.get(Constants.STATUS));
        assertEquals(cachedQnsSet, result.get(Constants.QUESTION_SET));
    }

    @Test
    void getAssessmentContent_cacheMissApiSuccessMatchesChildBuildsQuestionSet() {
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(extServerProperties.getKmBaseHost()).thenReturn("http://km-host");
        when(extServerProperties.getContentHierarchyDetailEndPoint()).thenReturn("/content/{courseId}/{hierarchyType}");

        Map<String, Object> childMap = new HashMap<>();
        childMap.put("identifier", "assess1");
        childMap.put("artifactUrl", "http://files/assess1.json");
        List<Map<String, Object>> children = new ArrayList<>();
        children.add(childMap);
        Map<String, Object> contentMap = new HashMap<>();
        contentMap.put("children", children);
        Map<String, Object> resultWrapper = new HashMap<>();
        resultWrapper.put("content", contentMap);
        Map<String, Object> hierarchyResponse = new HashMap<>();
        hierarchyResponse.put("responseCode", "Ok");
        hierarchyResponse.put("result", resultWrapper);

        Map<String, Object> questionSetJsonResponse = new HashMap<>();
        questionSetJsonResponse.put("timeLimit", 30);
        questionSetJsonResponse.put("isAssessment", true);

        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(eq("http://km-host/content/course1/detail"), anyMap()))
                .thenReturn(hierarchyResponse);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(eq("http://files/assess1.json"), anyMap()))
                .thenReturn(questionSetJsonResponse);

        QuestionSet cleanedQuestionSet = new QuestionSet();
        cleanedQuestionSet.setTimeLimit(30);
        when(assessUtilServ.removeAssessmentAnsKey(any())).thenReturn(cleanedQuestionSet);

        Map<String, Object> result = service.getAssessmentContent("course1", "assess1");

        assertEquals(Constants.SUCCESSFUL, result.get(Constants.STATUS));
        assertEquals(cleanedQuestionSet, result.get(Constants.QUESTION_SET));
    }

    @Test
    void getAssessmentContent_cacheMissApiNotOkReturnsEmptyResult() {
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(extServerProperties.getKmBaseHost()).thenReturn("http://km-host");
        when(extServerProperties.getContentHierarchyDetailEndPoint()).thenReturn("/content/{courseId}/{hierarchyType}");

        Map<String, Object> hierarchyResponse = new HashMap<>();
        hierarchyResponse.put("responseCode", "FAILED");
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(hierarchyResponse);

        Map<String, Object> result = service.getAssessmentContent("course1", "assess1");

        assertTrue(result.isEmpty());
    }

    @Test
    void getAssessmentContent_exceptionReturnsFailedStatus() {
        when(redisCacheMgr.getCache(anyString())).thenThrow(new RuntimeException("redis down"));

        Map<String, Object> result = service.getAssessmentContent("course1", "assess1");

        assertEquals(Constants.FAILED, result.get(Constants.STATUS));
    }
}
