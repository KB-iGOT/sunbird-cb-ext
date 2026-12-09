package org.sunbird.cqfassessment.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.Gson;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.assessment.repo.AssessmentRepository;
import org.sunbird.assessment.service.AssessmentUtilServiceV2;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.cqfassessment.model.CQFAssessmentModel;

import java.io.IOException;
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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CQFAssessmentServiceImplTest {

    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private AssessmentUtilServiceV2 assessUtilServ;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private AssessmentRepository assessmentRepository;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private IndexerService indexerService;

    private CQFAssessmentServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new CQFAssessmentServiceImpl(accessTokenValidator, cassandraOperation, assessUtilServ,
                serverProperties, new ObjectMapper(), assessmentRepository, outboundRequestHandlerService,
                indexerService);

        // Common non-null stubs so anyString()/anyMap() matchers downstream (ES index/type, outbound URLs)
        // don't silently mismatch against null and short-circuit branches with Mockito's default null/false.
        when(serverProperties.getQuestionSetHierarchyIndex()).thenReturn("cqf-index");
        when(serverProperties.getEsProfileIndexType()).thenReturn("cqf-type");
        when(serverProperties.getAssessmentHost()).thenReturn("http://assessment-host");
        when(serverProperties.getQuestionSetCreate()).thenReturn("/create");
        when(serverProperties.getQuestionSetRead()).thenReturn("/read/");
        when(serverProperties.getQuestionSetHierarchyUpdate()).thenReturn("/hierarchy/update");
        when(serverProperties.getQuestionSetHierarchy()).thenReturn("/hierarchy/");
        when(serverProperties.getSbApiKey()).thenReturn("api-key");
    }

    private Map<String, Object> validCreateRequest() {
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ASSESSMENT_ID_KEY, "assess-1");
        req.put(Constants.ACTIVE_STATUS, "active");
        return req;
    }

    // ---------------- createCQFAssessment ----------------

    @Test
    void createCQFAssessment_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.createCQFAssessment("token", validCreateRequest());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        verify(cassandraOperation, never()).insertRecord(anyString(), anyString(), anyMap());
    }

    @Test
    void createCQFAssessment_emptyRequestBodyReturnsValidationError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.createCQFAssessment("token", new HashMap<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("RequestBody is missing", response.getParams().getErrmsg());
    }

    @Test
    void createCQFAssessment_missingAssessmentIdReturnsValidationError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ACTIVE_STATUS, "active");

        SBApiResponse response = service.createCQFAssessment("token", req);

        assertEquals("Assessment Id is missing", response.getParams().getErrmsg());
    }

    @Test
    void createCQFAssessment_missingActiveStatusReturnsValidationError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ASSESSMENT_ID_KEY, "assess-1");

        SBApiResponse response = service.createCQFAssessment("token", req);

        assertEquals("Active status is missing", response.getParams().getErrmsg());
    }

    @Test
    void createCQFAssessment_successInsertsRecordAndDeactivatesExisting() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> rec = new HashMap<>();
        rec.put(Constants.ACTIVE_STATUS, "active");
        rec.put(Constants.ASSESSMENT_ID_KEY, "old-assess");
        existing.add(rec);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.CQF_ASSESSMENT_TRACKING), anyMap(), anyList()))
                .thenReturn(existing);
        SBApiResponse insertResp = new SBApiResponse();
        insertResp.setResponseCode(HttpStatus.OK);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResp);

        SBApiResponse response = service.createCQFAssessment("token", validCreateRequest());

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, times(1)).insertRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.CQF_ASSESSMENT_TRACKING), anyMap());
        verify(cassandraOperation, times(1)).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.CQF_ASSESSMENT_TRACKING), anyMap(), anyMap());
    }

    @Test
    void createCQFAssessment_inactiveStatusSkipsDeactivation() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        SBApiResponse insertResp = new SBApiResponse();
        insertResp.setResponseCode(HttpStatus.OK);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResp);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ASSESSMENT_ID_KEY, "assess-1");
        req.put(Constants.ACTIVE_STATUS, "inactive");

        SBApiResponse response = service.createCQFAssessment("token", req);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, never()).getRecordsByProperties(anyString(), anyString(), anyMap(), anyList());
    }

    // ---------------- updateCQFAssessment ----------------

    @Test
    void updateCQFAssessment_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.updateCQFAssessment(validCreateRequest(), "token", "assess-1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateCQFAssessment_invalidRequestReturnsValidationError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.updateCQFAssessment(new HashMap<>(), "token", "assess-1");

        assertEquals("RequestBody is missing", response.getParams().getErrmsg());
    }

    @Test
    void updateCQFAssessment_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> updateResult = new HashMap<>();
        updateResult.put(Constants.RESULT, Constants.SUCCESSFUL);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResult);

        SBApiResponse response = service.updateCQFAssessment(validCreateRequest(), "token", "assess-1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.CQF_ASSESSMENT_DATA));
    }

    // ---------------- getCQFAssessment ----------------

    @Test
    void getCQFAssessment_blankUserIdReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.getCQFAssessment("token", "assess-1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void getCQFAssessment_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> cassResult = new HashMap<>();
        cassResult.put(Constants.ASSESSMENT_ID_KEY, "assess-1");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList(), anyString()))
                .thenReturn(cassResult);

        SBApiResponse response = service.getCQFAssessment("token", "assess-1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(cassResult, response.getResult().get(Constants.CQF_ASSESSMENT_DATA));
    }

    // ---------------- listCQFAssessments ----------------

    @Test
    void listCQFAssessments_blankUserIdReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.listCQFAssessments("token", new HashMap<>());

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    private Map<String, Object> listRequestBody() {
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.FIELD, "name");
        req.put(Constants.CURRENT_PAGE, "1");
        req.put(Constants.PAGE_SIZE, "10");
        return req;
    }

    @Test
    void listCQFAssessments_indexNotPresentReturnsEmptyResult() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(indexerService.isIndexPresent(anyString())).thenReturn(false);

        SBApiResponse response = service.listCQFAssessments("token", listRequestBody());

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(new ArrayList<>(), response.getResult().get(Constants.CQF_ASSESSMENT_DATA));
    }

    @Test
    void listCQFAssessments_withFilterAndEsResultsReturnsData() throws IOException {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(serverProperties.getQuestionSetHierarchyIndex()).thenReturn("cqf-index");
        when(serverProperties.getEsProfileIndexType()).thenReturn("cqf-type");
        when(indexerService.isIndexPresent(anyString())).thenReturn(true);

        SearchHit hit = mock(SearchHit.class);
        Map<String, Object> hitSource = new HashMap<>();
        hitSource.put(Constants.IDENTIFIER, "q1");
        when(hit.getSourceAsMap()).thenReturn(hitSource);

        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        when(searchHits.getTotalHits()).thenReturn(1L);

        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        Map<String, Object> req = listRequestBody();
        List<Map<String, Object>> filterColumns = new ArrayList<>();
        Map<String, Object> filter = new HashMap<>();
        filter.put("status", "active");
        filterColumns.add(filter);
        req.put(Constants.FILTER, filterColumns);

        SBApiResponse response = service.listCQFAssessments("token", req);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1L, response.getResult().get(Constants.TOTAL_COUNT));
        List<?> resultList = (List<?>) response.getResult().get(Constants.CQF_ASSESSMENT_DATA);
        assertEquals(1, resultList.size());
    }

    @Test
    void listCQFAssessments_ioExceptionIsCaught() throws IOException {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(serverProperties.getQuestionSetHierarchyIndex()).thenReturn("cqf-index");
        when(serverProperties.getEsProfileIndexType()).thenReturn("cqf-type");
        when(indexerService.isIndexPresent(anyString())).thenReturn(true);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenThrow(new IOException("es down"));

        SBApiResponse response = service.listCQFAssessments("token", listRequestBody());

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(new ArrayList<>(), response.getResult().get(Constants.CQF_ASSESSMENT_DATA));
    }

    // ---------------- checkActiveCqfAssessments ----------------

    @Test
    void checkActiveCqfAssessments_activeStatusDeactivatesExistingActiveRecords() {
        List<Map<String, Object>> records = new ArrayList<>();
        Map<String, Object> activeRecord = new HashMap<>();
        activeRecord.put(Constants.ACTIVE_STATUS, "active");
        activeRecord.put(Constants.ASSESSMENT_ID_KEY, "old-1");
        records.add(activeRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList())).thenReturn(records);

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ACTIVE_STATUS, "active");
        service.checkActiveCqfAssessments(requestBody);

        verify(cassandraOperation, times(1)).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void checkActiveCqfAssessments_noActiveRecordsDoesNotUpdate() {
        List<Map<String, Object>> records = new ArrayList<>();
        Map<String, Object> inactiveRecord = new HashMap<>();
        inactiveRecord.put(Constants.ACTIVE_STATUS, "inactive");
        records.add(inactiveRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList())).thenReturn(records);

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ACTIVE_STATUS, "active");
        service.checkActiveCqfAssessments(requestBody);

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void checkActiveCqfAssessments_nonActiveStatusSkipsCheck() {
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ACTIVE_STATUS, "inactive");

        service.checkActiveCqfAssessments(requestBody);

        verify(cassandraOperation, never()).getRecordsByProperties(anyString(), anyString(), anyMap(), anyList());
    }

    // ---------------- readUserSubmittedAssessmentRecords ----------------

    @Test
    void readUserSubmittedAssessmentRecords_delegatesToCassandra() {
        List<Map<String, Object>> records = Collections.singletonList(new HashMap<>());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(records);

        CQFAssessmentModel model = new CQFAssessmentModel("user1", "assess-1", "content-1", "v1");
        List<Map<String, Object>> result = service.readUserSubmittedAssessmentRecords(model);

        assertEquals(records, result);
    }

    // ---------------- readAssessment ----------------

    private Map<String, Object> assessmentAllDetailPractice() {
        Map<String, Object> detail = new HashMap<>();
        detail.put(Constants.PRIMARY_CATEGORY, Constants.PRACTICE_QUESTION_SET);
        detail.put("someLevelParam", "value1");
        List<Map<String, Object>> children = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.IDENTIFIER, "section1");
        List<Map<String, Object>> questions = new ArrayList<>();
        Map<String, Object> question = new HashMap<>();
        question.put(Constants.IDENTIFIER, "q1");
        questions.add(question);
        section.put(Constants.CHILDREN, questions);
        children.add(section);
        detail.put(Constants.CHILDREN, children);
        return detail;
    }

    private void stubLevelAndSectionParams() {
        when(serverProperties.getAssessmentLevelParams()).thenReturn(Arrays.asList(Constants.PRIMARY_CATEGORY, "someLevelParam"));
        when(serverProperties.getAssessmentSectionParams()).thenReturn(Collections.singletonList(Constants.IDENTIFIER));
    }

    @Test
    void readAssessment_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.readAssessment("assess-1", "token", false, "content-1", "v1");

        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void readAssessment_emptyHierarchyReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(new HashMap<>());

        SBApiResponse response = service.readAssessment("assess-1", "token", false, "content-1", "v1");

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.ASSESSMENT_HIERARCHY_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void readAssessment_practiceQuestionSetReturnsQuestionSet() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString()))
                .thenReturn(assessmentAllDetailPractice());
        stubLevelAndSectionParams();

        SBApiResponse response = service.readAssessment("assess-1", "token", false, "content-1", "v1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_editModeUsesAssessServiceAndReturnsQuestionSet() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = assessmentAllDetailPractice();
        detail.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        when(assessUtilServ.fetchHierarchyFromAssessServc(anyString(), anyString())).thenReturn(detail);
        stubLevelAndSectionParams();

        SBApiResponse response = service.readAssessment("assess-1", "token", true, "content-1", "v1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
        verify(assessUtilServ, never()).readAssessmentHierarchyFromCache(anyString(), anyBoolean(), anyString());
    }

    @Test
    void readAssessment_firstTimeAssessmentPersistsData() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = assessmentAllDetailPractice();
        detail.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(detail);
        stubLevelAndSectionParams();
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(new ArrayList<>());
        when(assessmentRepository.addUserCQFAssesmentDataToDB(any(), anyMap(), eq(Constants.NOT_SUBMITTED))).thenReturn(true);

        SBApiResponse response = service.readAssessment("assess-1", "token", false, "content-1", "v1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
        verify(assessmentRepository).addUserCQFAssesmentDataToDB(any(), anyMap(), eq(Constants.NOT_SUBMITTED));
    }

    @Test
    void readAssessment_firstTimeAssessmentPersistFailureSetsErrorDetails() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = assessmentAllDetailPractice();
        detail.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(detail);
        stubLevelAndSectionParams();
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(new ArrayList<>());
        when(assessmentRepository.addUserCQFAssesmentDataToDB(any(), anyMap(), eq(Constants.NOT_SUBMITTED))).thenReturn(false);

        SBApiResponse response = service.readAssessment("assess-1", "token", false, "content-1", "v1");

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.ASSESSMENT_DATA_START_TIME_NOT_UPDATED, response.getParams().getErrmsg());
    }

    @Test
    void readAssessment_ongoingAssessmentReturnsStoredQuestionSet() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = assessmentAllDetailPractice();
        detail.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(detail);
        stubLevelAndSectionParams();

        Map<String, Object> storedQuestionSet = new HashMap<>();
        storedQuestionSet.put("storedKey", "storedValue");
        String json = new Gson().toJson(storedQuestionSet);
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        existingRecord.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, json);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(existingRecord));

        SBApiResponse response = service.readAssessment("assess-1", "token", false, "content-1", "v1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<?, ?> questionSet = (Map<?, ?>) response.getResult().get(Constants.QUESTION_SET);
        assertEquals("storedValue", questionSet.get("storedKey"));
    }

    @Test
    void readAssessment_submittedAssessmentRereadsFreshData() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = assessmentAllDetailPractice();
        detail.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(detail);
        stubLevelAndSectionParams();

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.SUBMITTED);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(existingRecord));

        SBApiResponse response = service.readAssessment("assess-1", "token", false, "content-1", "v1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void readAssessment_exceptionIsCaughtAndLogged() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token failure"));

        SBApiResponse response = service.readAssessment("assess-1", "token", false, "content-1", "v1");

        assertNotNull(response);
    }

    // ---------------- processAssessment (public) ----------------

    @Test
    void processAssessment_emptyExistingDataGoesToFirstTimePath() {
        Map<String, Object> detail = assessmentAllDetailPractice();
        detail.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        stubLevelAndSectionParams();
        when(assessmentRepository.addUserCQFAssesmentDataToDB(any(), anyMap(), eq(Constants.NOT_SUBMITTED))).thenReturn(true);
        SBApiResponse response = org.sunbird.common.util.ProjectUtil.createDefaultResponse(Constants.API_READ_ASSESSMENT);

        SBApiResponse result = service.processAssessment(detail, response, new ArrayList<>(),
                new CQFAssessmentModel("user1", "assess-1", "content-1", "v1"));

        assertNotNull(result.getResult().get(Constants.QUESTION_SET));
    }

    @Test
    void processAssessment_nonEmptyExistingDataGoesToExistingPath() {
        Map<String, Object> detail = assessmentAllDetailPractice();
        detail.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        stubLevelAndSectionParams();
        SBApiResponse response = org.sunbird.common.util.ProjectUtil.createDefaultResponse(Constants.API_READ_ASSESSMENT);
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.SUBMITTED);

        SBApiResponse result = service.processAssessment(detail, response, Collections.singletonList(existingRecord),
                new CQFAssessmentModel("user1", "assess-1", "content-1", "v1"));

        assertNotNull(result.getResult().get(Constants.QUESTION_SET));
    }

    // ---------------- createResponseMapWithProperStructure (public) ----------------

    @Test
    void createResponseMapWithProperStructure_mapsAllFields() {
        Map<String, Object> hierarchySection = new HashMap<>();
        hierarchySection.put(Constants.IDENTIFIER, "sec1");
        hierarchySection.put(Constants.OBJECT_TYPE, "Section");
        hierarchySection.put(Constants.PRIMARY_CATEGORY, "cat1");
        hierarchySection.put(Constants.MINIMUM_PASS_PERCENTAGE, 40);
        hierarchySection.put(Constants.NAME, "Section 1");

        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.OVERALL_SECTION_PERCENTAGE_SCORE, 10.0);
        resultMap.put(Constants.ACHIEVED_PERCENTAGE_SCORE, 8.0);
        resultMap.put(Constants.SECTION_LEVEL_PERCENTAGE, 80.0);
        resultMap.put(Constants.ACHIEVED_MARKS_FOR_SECTION, 8.0);
        resultMap.put(Constants.TOTAL_MARKS_FOR_SECTION, 10);
        resultMap.put(Constants.CHILDREN, new ArrayList<>());
        resultMap.put(Constants.SECTION_RESULT, Constants.PASS);

        Map<String, Object> response = service.createResponseMapWithProperStructure(hierarchySection, resultMap);

        assertEquals("sec1", response.get(Constants.IDENTIFIER));
        assertEquals("Section", response.get(Constants.OBJECT_TYPE));
        assertEquals("cat1", response.get(Constants.PRIMARY_CATEGORY));
        assertEquals(40, response.get(Constants.PASS_PERCENTAGE));
        assertEquals("Section 1", response.get(Constants.NAME));
        assertEquals(Constants.PASS, response.get(Constants.SECTION_RESULT));
    }

    // ---------------- getMaxMarksForQustions (public) ----------------

    @Test
    void getMaxMarksForQustions_computesMaxPerQuestionAndHandlesInvalidValues() {
        Map<String, Object> optionWeightages = new HashMap<>();
        Map<String, Integer> weightagesQ1 = new HashMap<>();
        weightagesQ1.put("1", 5);
        weightagesQ1.put("2", 10);
        optionWeightages.put("q1", weightagesQ1);

        Map<String, Integer> weightagesQ2 = new HashMap<>();
        weightagesQ2.put("1", 3);
        optionWeightages.put("q2", weightagesQ2);

        Map<String, Object> result = service.getMaxMarksForQustions(optionWeightages);

        assertEquals(10, result.get("q1"));
        assertEquals(3, result.get("q2"));
    }

    @Test
    void getMaxMarksForQustions_nullWeightageValue_logsAndIgnoresInvalidEntry() {
        Map<String, Object> optionWeightages = new HashMap<>();
        Map<String, Integer> weightagesQ1 = new HashMap<>();
        weightagesQ1.put("1", 5);
        // A null weightage makes String.valueOf(...) produce "null", which fails
        // Integer.parseInt(...), exercising the NumberFormatException catch branch.
        weightagesQ1.put("2", null);
        optionWeightages.put("q1", weightagesQ1);

        Map<String, Object> result = service.getMaxMarksForQustions(optionWeightages);

        assertEquals(5, result.get("q1"));
    }

    // ---------------- validateCQFAssessment (public) ----------------

    /**
     * Builds a question map keyed by identifier with two independent option lists:
     * - editorState.options: used by getOptionWeightages/getMaxMarksForQustions, keyed by
     *   option.value.value (correctIndexValue -> weightage).
     * - choices.options: used by processNotApplicableValueInOptions/findNotApplicableValueOption,
     *   which records the LIST POSITION of the option whose value.body contains "Not Applicable".
     *   naChoicePosition controls that position explicitly so tests can make it collide with, or
     *   differ from, the submitted "marked" index on purpose.
     */
    private Map<String, Object> mcqMcaWQuestion(String identifier, String correctIndexValue, int weightage, int naChoicePosition) {
        Map<String, Object> question = new HashMap<>();
        question.put(Constants.IDENTIFIER, identifier);
        question.put(Constants.QUESTION_TYPE, Constants.MCQ_MCA_W);

        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> option1 = new HashMap<>();
        Map<String, Object> value1 = new HashMap<>();
        value1.put(Constants.VALUE, correctIndexValue);
        option1.put(Constants.VALUE, value1);
        option1.put(Constants.ANSWER, weightage);
        options.add(option1);
        Map<String, Object> editorState = new HashMap<>();
        editorState.put(Constants.OPTIONS, options);
        question.put(Constants.EDITOR_STATE, editorState);

        List<Map<String, Object>> choiceOptions = new ArrayList<>();
        for (int i = 0; i <= naChoicePosition; i++) {
            Map<String, Object> choice = new HashMap<>();
            Map<String, Object> value = new HashMap<>();
            value.put(Constants.BODY, i == naChoicePosition ? Constants.NOT_APPLICABLE : ("Option " + i));
            choice.put(Constants.VALUE, value);
            choiceOptions.add(choice);
        }
        Map<String, Object> choices = new HashMap<>();
        choices.put(Constants.OPTIONS, choiceOptions);
        question.put(Constants.CHOICES, choices);
        return question;
    }

    private Map<String, Object> userSubmittedQuestion(String identifier, String markedIndex) {
        Map<String, Object> question = new HashMap<>();
        question.put(Constants.IDENTIFIER, identifier);
        question.put(Constants.QUESTION_TYPE, Constants.MCQ_MCA_W);
        List<Map<String, Object>> submittedOptions = new ArrayList<>();
        if (markedIndex != null) {
            Map<String, Object> submittedOption = new HashMap<>();
            submittedOption.put(Constants.INDEX, markedIndex);
            submittedOptions.add(submittedOption);
        }
        Map<String, Object> editorState = new HashMap<>();
        editorState.put(Constants.OPTIONS, submittedOptions);
        question.put(Constants.EDITOR_STATE, editorState);
        return question;
    }

    @Test
    void validateCQFAssessment_questionOptionWeightageScoresCorrectlyAndPasses() {
        Map<String, Object> questionSetDetailsMap = new HashMap<>();
        questionSetDetailsMap.put(Constants.ASSESSMENT_TYPE, Constants.QUESTION_OPTION_WEIGHTAGE);
        questionSetDetailsMap.put(Constants.MINIMUM_PASS_PERCENTAGE, 50);
        questionSetDetailsMap.put(Constants.SECTION_WEIGHTAGE, 100.0);

        List<String> originalQuestionList = Collections.singletonList("q1");
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", mcqMcaWQuestion("q1", "1", 10, 2));

        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(userSubmittedQuestion("q1", "1"));

        Map<String, Object> result = service.validateCQFAssessment(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(0, result.get(Constants.BLANK));
        assertEquals(Constants.PASS, result.get(Constants.SECTION_RESULT));
        assertEquals(10.0, (double) result.get(Constants.ACHIEVED_MARKS_FOR_SECTION), 0.001);
        assertEquals(10, result.get(Constants.TOTAL_MARKS_FOR_SECTION));
    }

    @Test
    void validateCQFAssessment_blankAnswerIncrementsBlankCountAndMarksResultBlank() {
        Map<String, Object> questionSetDetailsMap = new HashMap<>();
        questionSetDetailsMap.put(Constants.ASSESSMENT_TYPE, Constants.QUESTION_OPTION_WEIGHTAGE);
        questionSetDetailsMap.put(Constants.MINIMUM_PASS_PERCENTAGE, 50);
        questionSetDetailsMap.put(Constants.SECTION_WEIGHTAGE, 100.0);

        List<String> originalQuestionList = Collections.singletonList("q1");
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", mcqMcaWQuestion("q1", "1", 10, 2));

        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(userSubmittedQuestion("q1", null));

        Map<String, Object> result = service.validateCQFAssessment(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
        assertEquals(Constants.BLANK, userQuestionList.get(0).get(Constants.RESULT));
        assertEquals(Constants.FAIL, result.get(Constants.SECTION_RESULT));
    }

    @Test
    void validateCQFAssessment_notApplicableMarkedOptionExcludesFromTotal() {
        Map<String, Object> questionSetDetailsMap = new HashMap<>();
        questionSetDetailsMap.put(Constants.ASSESSMENT_TYPE, Constants.QUESTION_OPTION_WEIGHTAGE);
        questionSetDetailsMap.put(Constants.MINIMUM_PASS_PERCENTAGE, 0);
        questionSetDetailsMap.put(Constants.SECTION_WEIGHTAGE, 100.0);

        List<String> originalQuestionList = Collections.singletonList("q1");
        Map<String, Object> questionMap = new HashMap<>();
        // The "Not Applicable" choice is deliberately placed at list-position 1, matching the
        // submitted marked index "1" below, so the question is excluded from the section total.
        Map<String, Object> q = mcqMcaWQuestion("q1", "1", 10, 1);
        questionMap.put("q1", q);

        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(userSubmittedQuestion("q1", "1"));

        Map<String, Object> result = service.validateCQFAssessment(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        // marked index "1" equals the NA index "1", so the question's max marks must NOT be added to the total.
        assertEquals(0, result.get(Constants.TOTAL_MARKS_FOR_SECTION));
    }

    @Test
    void validateCQFAssessment_exceptionIsCaughtAndReturnsEmptyMap() {
        // missing ASSESSMENT_TYPE causes a NullPointerException internally, which must be caught.
        Map<String, Object> questionSetDetailsMap = new HashMap<>();

        Map<String, Object> result = service.validateCQFAssessment(questionSetDetailsMap, new ArrayList<>(), new ArrayList<>(), new HashMap<>());

        assertTrue(result.isEmpty());
    }

    // ---------------- submitCQFAssessment ----------------

    @Test
    void submitCQFAssessment_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.submitCQFAssessment(new HashMap<>(), "token", false);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void submitCQFAssessment_missingIdentifierReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.submitCQFAssessment(new HashMap<>(), "token", false);

        assertEquals(Constants.INVALID_ASSESSMENT_ID, response.getParams().getErrmsg());
    }

    @Test
    void submitCQFAssessment_missingVersionKeyReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.IDENTIFIER, "assess-1");

        SBApiResponse response = service.submitCQFAssessment(req, "token", false);

        assertEquals(Constants.VERSION_KEY_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void submitCQFAssessment_blankVersionKeyReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.IDENTIFIER, "assess-1");
        req.put(Constants.VERSION_KEY, "");

        SBApiResponse response = service.submitCQFAssessment(req, "token", false);

        assertEquals(Constants.VERSION_KEY_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void submitCQFAssessment_missingConsentIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.IDENTIFIER, "assess-1");
        req.put(Constants.VERSION_KEY, "v1");

        SBApiResponse response = service.submitCQFAssessment(req, "token", false);

        assertEquals(Constants.CONSENT_ID_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void submitCQFAssessment_blankConsentIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.IDENTIFIER, "assess-1");
        req.put(Constants.VERSION_KEY, "v1");
        req.put(Constants.CONSENT_ID, "");

        SBApiResponse response = service.submitCQFAssessment(req, "token", false);

        assertEquals(Constants.CONSENT_ID_EMPTY, response.getParams().getErrmsg());
    }

    private Map<String, Object> baseSubmitRequest() {
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.IDENTIFIER, "assess-1");
        req.put(Constants.VERSION_KEY, "v1");
        req.put(Constants.CONSENT_ID, "consent-1");
        req.put(Constants.CONTENT_ID_KEY, "content-1");
        return req;
    }

    @Test
    void submitCQFAssessment_emptyHierarchyReturnsReadAssessmentFailed() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(new HashMap<>());

        SBApiResponse response = service.submitCQFAssessment(baseSubmitRequest(), "token", false);

        assertEquals(Constants.READ_ASSESSMENT_FAILED, response.getParams().getErrmsg());
    }

    private Map<String, Object> hierarchyWithSections(String primaryCategory, String assessmentType) {
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.PRIMARY_CATEGORY, primaryCategory);
        hierarchy.put(Constants.ASSESSMENT_TYPE, assessmentType);
        List<Map<String, Object>> children = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.IDENTIFIER, "sec1");
        section.put(Constants.MINIMUM_PASS_PERCENTAGE, 0);
        section.put(Constants.SECTION_WEIGHTAGE, "100");
        section.put(Constants.TOTAL_MARKS, 10);
        children.add(section);
        hierarchy.put(Constants.CHILDREN, children);
        return hierarchy;
    }

    private Map<String, Object> submitRequestSection(String markedIndex) {
        Map<String, Object> req = baseSubmitRequest();
        List<Map<String, Object>> children = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.IDENTIFIER, "sec1");
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(userSubmittedQuestion("q1", markedIndex));
        section.put(Constants.CHILDREN, questions);
        children.add(section);
        req.put(Constants.CHILDREN, children);
        return req;
    }

    @Test
    void submitCQFAssessment_practiceQuestionSetSuccessPath() throws IOException {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = hierarchyWithSections(Constants.PRACTICE_QUESTION_SET, Constants.QUESTION_OPTION_WEIGHTAGE);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", mcqMcaWQuestion("q1", "1", 10, 2));
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), eq(false), anyString())).thenReturn(questionMap);

        SBApiResponse response = service.submitCQFAssessment(submitRequestSection("1"), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.OVERALL_ASSESSMENT_SCORE));
        verify(assessmentRepository).updateCQFAssesmentDataToDB(anyMap(), anyMap(), anyMap(), eq(Constants.SUBMITTED), eq(null));
    }

    @Test
    void submitCQFAssessment_editModeSkipsExistingDataValidation() throws IOException {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = hierarchyWithSections("Not Practice", Constants.QUESTION_OPTION_WEIGHTAGE);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(true), anyString())).thenReturn(hierarchy);
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", mcqMcaWQuestion("q1", "1", 10, 2));
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), eq(true), anyString())).thenReturn(questionMap);

        SBApiResponse response = service.submitCQFAssessment(submitRequestSection("1"), "token", true);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, never()).getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null));
    }

    @Test
    void submitCQFAssessment_noExistingUserDataReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = hierarchyWithSections("Not Practice", Constants.QUESTION_OPTION_WEIGHTAGE);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.submitCQFAssessment(submitRequestSection("1"), "token", false);

        assertEquals(Constants.USER_ASSESSMENT_DATA_NOT_PRESENT, response.getParams().getErrmsg());
    }

    @Test
    void submitCQFAssessment_wrongSectionDetailsReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = hierarchyWithSections("Not Practice", Constants.QUESTION_OPTION_WEIGHTAGE);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, "{}");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(existingRecord));

        Map<String, Object> req = baseSubmitRequest();
        List<Map<String, Object>> children = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.IDENTIFIER, "wrong-section");
        section.put(Constants.CHILDREN, new ArrayList<>());
        children.add(section);
        req.put(Constants.CHILDREN, children);

        SBApiResponse response = service.submitCQFAssessment(req, "token", false);

        assertEquals(Constants.WRONG_SECTION_DETAILS, response.getParams().getErrmsg());
    }

    @Test
    void submitCQFAssessment_questionReadFailureReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = hierarchyWithSections("Not Practice", Constants.QUESTION_OPTION_WEIGHTAGE);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);
        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, "");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(existingRecord));

        SBApiResponse response = service.submitCQFAssessment(submitRequestSection("1"), "token", false);

        assertEquals(Constants.ASSESSMENT_SUBMIT_QUESTION_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void submitCQFAssessment_invalidQuestionIdsReturnsError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = hierarchyWithSections("Not Practice", Constants.QUESTION_OPTION_WEIGHTAGE);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);

        Map<String, Object> storedAssessment = new HashMap<>();
        List<Map<String, Object>> storedSections = new ArrayList<>();
        Map<String, Object> storedSection = new HashMap<>();
        storedSection.put(Constants.CHILD_NODES, Collections.singletonList("different-question"));
        storedSections.add(storedSection);
        storedAssessment.put(Constants.CHILDREN, storedSections);
        String storedJson = new ObjectMapper().writeValueAsString(storedAssessment);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, storedJson);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(existingRecord));

        SBApiResponse response = service.submitCQFAssessment(submitRequestSection("1"), "token", false);

        assertEquals(Constants.ASSESSMENT_SUBMIT_INVALID_QUESTION, response.getParams().getErrmsg());
    }

    @Test
    void submitCQFAssessment_matchingQuestionIdsSucceeds() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = hierarchyWithSections("Not Practice", Constants.QUESTION_OPTION_WEIGHTAGE);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);

        Map<String, Object> storedAssessment = new HashMap<>();
        List<Map<String, Object>> storedSections = new ArrayList<>();
        Map<String, Object> storedSection = new HashMap<>();
        storedSection.put(Constants.CHILD_NODES, Collections.singletonList("q1"));
        storedSections.add(storedSection);
        storedAssessment.put(Constants.CHILDREN, storedSections);
        String storedJson = new ObjectMapper().writeValueAsString(storedAssessment);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, storedJson);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(existingRecord));

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", mcqMcaWQuestion("q1", "1", 10, 2));
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), eq(false), anyString())).thenReturn(questionMap);

        SBApiResponse response = service.submitCQFAssessment(submitRequestSection("1"), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.OVERALL_ASSESSMENT_SCORE));
    }

    @Test
    void submitCQFAssessment_writeToDbExceptionIsSwallowed() throws IOException {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = hierarchyWithSections(Constants.PRACTICE_QUESTION_SET, Constants.QUESTION_OPTION_WEIGHTAGE);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", mcqMcaWQuestion("q1", "1", 10, 2));
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), eq(false), anyString())).thenReturn(questionMap);
        org.mockito.Mockito.doThrow(new RuntimeException("db write failed"))
                .when(assessmentRepository).updateCQFAssesmentDataToDB(anyMap(), anyMap(), anyMap(), anyString(), eq(null));

        SBApiResponse response = service.submitCQFAssessment(submitRequestSection("1"), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void submitCQFAssessment_genericExceptionIsCaughtByOuterTryCatch() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        // Hierarchy missing ASSESSMENT_TYPE triggers an NPE deep in the processing loop,
        // which must be caught by the outer try/catch in submitCQFAssessment.
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.PRIMARY_CATEGORY, Constants.PRACTICE_QUESTION_SET);
        List<Map<String, Object>> children = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.IDENTIFIER, "sec1");
        children.add(section);
        hierarchy.put(Constants.CHILDREN, children);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);

        SBApiResponse response = service.submitCQFAssessment(submitRequestSection("1"), "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================== createCQFQuestionSet ==================

    private Map<String, Object> wrapWithResult(Map<String, Object> inner) {
        Map<String, Object> wrapper = new HashMap<>();
        wrapper.put(Constants.RESULT, inner);
        return wrapper;
    }

    @Test
    void createCQFQuestionSet_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.createCQFQuestionSet("token", new HashMap<>());

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void createCQFQuestionSet_successCreatesNewEntityWhenNotExisting() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> createdQSet = new HashMap<>();
        createdQSet.put(Constants.IDENTIFIER, "qs1");
        createdQSet.put(Constants.VERSION_KEY, "v1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(wrapWithResult(createdQSet));

        Map<String, Object> questionSetInner = new HashMap<>();
        questionSetInner.put("field", "value");
        Map<String, Object> readWrapper = new HashMap<>();
        readWrapper.put(Constants.QUESTION_SET_LOWER_CASE, questionSetInner);
        Map<String, Object> readResultWrapper = new HashMap<>();
        readResultWrapper.put("result", readWrapper);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(readResultWrapper);

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(org.elasticsearch.rest.RestStatus.CREATED);

        SBApiResponse response = service.createCQFQuestionSet("token", new HashMap<>());

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals("qs1", response.getResult().get(Constants.IDENTIFIER));
        assertEquals(false, response.getResult().get(Constants.IS_CQF_ASSESSMENT_ACTIVE));
        verify(indexerService).addEntity(anyString(), anyString(), anyString(), anyMap());
        verify(indexerService, never()).updateEntity(anyString(), anyString(), anyString(), anyMap());
    }

    @Test
    void createCQFQuestionSet_existingEntityUpdatesInsteadOfAdding() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> createdQSet = new HashMap<>();
        createdQSet.put(Constants.IDENTIFIER, "qs1");
        createdQSet.put(Constants.VERSION_KEY, "v1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(wrapWithResult(createdQSet));
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(new HashMap<>());

        Map<String, Object> existingEs = new HashMap<>();
        existingEs.put("already", "present");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existingEs);
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(org.elasticsearch.rest.RestStatus.OK);

        SBApiResponse response = service.createCQFQuestionSet("token", new HashMap<>());

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(indexerService).updateEntity(anyString(), anyString(), anyString(), anyMap());
        verify(indexerService, never()).addEntity(anyString(), anyString(), anyString(), anyMap());
    }

    @Test
    void createCQFQuestionSet_esFailureReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> createdQSet = new HashMap<>();
        createdQSet.put(Constants.IDENTIFIER, "qs1");
        createdQSet.put(Constants.VERSION_KEY, "v1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(wrapWithResult(createdQSet));
        Map<String, Object> readWrapper = new HashMap<>();
        readWrapper.put(Constants.QUESTION_SET_LOWER_CASE, new HashMap<>());
        Map<String, Object> readResultWrapper = new HashMap<>();
        readResultWrapper.put("result", readWrapper);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(readResultWrapper);
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(org.elasticsearch.rest.RestStatus.INTERNAL_SERVER_ERROR);

        SBApiResponse response = service.createCQFQuestionSet("token", new HashMap<>());

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals("Failed to add details to ES Service", response.getParams().getErrmsg());
    }

    // ================== updateCQFQuestionSet ==================

    private Map<String, Object> updateQuestionSetRequestBody(String identifier) {
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(identifier, new HashMap<>());
        Map<String, Object> data = new HashMap<>();
        data.put(Constants.HIERARCHY, hierarchy);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.DATA, data);
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.REQUEST, request);
        return req;
    }

    @Test
    void updateCQFQuestionSet_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.updateCQFQuestionSet("token", new HashMap<>());

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void updateCQFQuestionSet_successUpdatesExistingEntity() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> patchResultInner = new HashMap<>();
        patchResultInner.put(Constants.IDENTIFIER, "qs1");
        patchResultInner.put(Constants.IDENTIFIERS, Collections.singletonList("qs1"));
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), anyMap(), anyMap()))
                .thenReturn(wrapWithResult(patchResultInner));

        Map<String, Object> questionSetData = new HashMap<>();
        questionSetData.put("field", "value");
        Map<String, Object> hierarchyResultMap = new HashMap<>();
        hierarchyResultMap.put("QuestionSet", questionSetData);
        Map<String, Object> fetchResultWrapper = new HashMap<>();
        fetchResultWrapper.put(Constants.RESULT, hierarchyResultMap);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(fetchResultWrapper);

        Map<String, Object> existingEs = new HashMap<>();
        existingEs.put("already", "present");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existingEs);
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(org.elasticsearch.rest.RestStatus.OK);

        SBApiResponse response = service.updateCQFQuestionSet("token", updateQuestionSetRequestBody("qs1"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals("qs1", response.getResult().get(Constants.IDENTIFIER));
    }

    @Test
    void updateCQFQuestionSet_esFailureReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> patchResultInner = new HashMap<>();
        patchResultInner.put(Constants.IDENTIFIER, "qs1");
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), anyMap(), anyMap()))
                .thenReturn(wrapWithResult(patchResultInner));

        Map<String, Object> questionSetData = new HashMap<>();
        Map<String, Object> hierarchyResultMap = new HashMap<>();
        hierarchyResultMap.put("QuestionSet", questionSetData);
        Map<String, Object> fetchResultWrapper = new HashMap<>();
        fetchResultWrapper.put(Constants.RESULT, hierarchyResultMap);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(fetchResultWrapper);

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(org.elasticsearch.rest.RestStatus.INTERNAL_SERVER_ERROR);

        SBApiResponse response = service.updateCQFQuestionSet("token", updateQuestionSetRequestBody("qs1"));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ================== readCQFAssessmentResult ==================

    private Map<String, Object> readResultRequest(String assessmentId, String contentId, String versionKey) {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        if (assessmentId != null) inner.put(Constants.ASSESSMENT_ID_KEY, assessmentId);
        if (contentId != null) inner.put(Constants.CONTENT_ID_KEY, contentId);
        if (versionKey != null) inner.put(Constants.VERSION_KEY, versionKey);
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.REQUEST, inner);
        return req;
    }

    @Test
    void readCQFAssessmentResult_blankUserIdReturnsError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.readCQFAssessmentResult(new HashMap<>(), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void readCQFAssessmentResult_missingRequestKeyReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.readCQFAssessmentResult(new HashMap<>(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_REQUEST, response.getParams().getErrmsg());
    }

    @Test
    void readCQFAssessmentResult_missingAssessmentIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.readCQFAssessmentResult(readResultRequest(null, "content-1", "v1"), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void readCQFAssessmentResult_noExistingDataReturnsEmptyResult() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.readCQFAssessmentResult(readResultRequest("assess-1", "content-1", "v1"), "token");

        assertEquals(new HashMap<>(), response.get(Constants.CQF_RESULTS));
    }

    @Test
    void readCQFAssessmentResult_inProgressRecordIsFlagged() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.STATUS, Constants.NOT_SUBMITTED);
        recordItem.put(Constants.USER_ID, "user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(recordItem));

        SBApiResponse response = service.readCQFAssessmentResult(readResultRequest("assess-1", "content-1", "v1"), "token");

        List<?> cqfResults = (List<?>) response.getResult().get(Constants.CQF_RESULTS);
        Map<?, ?> resultEntry = (Map<?, ?>) cqfResults.get(0);
        assertEquals(true, resultEntry.get(Constants.STATUS_IS_IN_PROGRESS));
    }

    @Test
    void readCQFAssessmentResult_submittedBlankResponseIsSkipped() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.STATUS, Constants.SUBMITTED);
        recordItem.put(Constants.SUBMIT_ASSESSMENT_RESPONSE_KEY, "");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(recordItem));

        SBApiResponse response = service.readCQFAssessmentResult(readResultRequest("assess-1", "content-1", "v1"), "token");

        List<?> cqfResults = (List<?>) response.getResult().get(Constants.CQF_RESULTS);
        assertTrue(cqfResults.isEmpty());
    }

    @Test
    void readCQFAssessmentResult_submittedWithResponseIsMerged() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> submitResponseMap = new HashMap<>();
        submitResponseMap.put(Constants.OVERALL_ASSESSMENT_SCORE, 85.0);
        String submitResponseJson = new ObjectMapper().writeValueAsString(submitResponseMap);
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.STATUS, Constants.SUBMITTED);
        recordItem.put(Constants.USER_ID, "user1");
        recordItem.put(Constants.SUBMIT_ASSESSMENT_RESPONSE_KEY, submitResponseJson);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(recordItem));

        SBApiResponse response = service.readCQFAssessmentResult(readResultRequest("assess-1", "content-1", "v1"), "token");

        List<?> cqfResults = (List<?>) response.getResult().get(Constants.CQF_RESULTS);
        Map<?, ?> resultEntry = (Map<?, ?>) cqfResults.get(0);
        assertEquals(false, resultEntry.get(Constants.STATUS_IS_IN_PROGRESS));
        assertEquals(85.0, resultEntry.get(Constants.OVERALL_ASSESSMENT_SCORE));
    }

    @Test
    void readCQFAssessmentResult_exceptionIsCaughtAndReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        // Missing contentId/versionKey triggers a NullPointerException on .toString(), which the method must catch.
        SBApiResponse response = service.readCQFAssessmentResult(readResultRequest("assess-1", null, null), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================== readQuestionList ==================

    private Map<String, Object> questionListRequestBody(String assessmentId, List<String> identifiers) {
        Map<String, Object> req = new HashMap<>();
        if (assessmentId != null) {
            req.put(Constants.ASSESSMENT_ID_KEY, assessmentId);
        }
        req.put(Constants.CONTENT_ID_KEY, "content-1");
        req.put(Constants.VERSION_KEY, "v1");
        if (identifiers != null) {
            Map<String, Object> search = new HashMap<>();
            search.put(Constants.IDENTIFIER, identifiers);
            Map<String, Object> request = new HashMap<>();
            request.put(Constants.SEARCH, search);
            req.put(Constants.REQUEST, request);
        }
        return req;
    }

    @Test
    void readQuestionList_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.readQuestionList(questionListRequestBody("assess-1", Collections.singletonList("q1")), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_blankAssessmentIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.readQuestionList(questionListRequestBody(null, Collections.singletonList("q1")), "token", false);

        assertEquals(Constants.ASSESSMENT_ID_KEY_IS_NOT_PRESENT_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_emptyIdentifierListReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.readQuestionList(questionListRequestBody("assess-1", null), "token", false);

        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_emptyHierarchyReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(new HashMap<>());

        SBApiResponse response = service.readQuestionList(questionListRequestBody("assess-1", Collections.singletonList("q1")), "token", false);

        assertEquals(Constants.ASSESSMENT_HIERARCHY_READ_FAILED, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_practiceQuestionSetSucceeds() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.PRIMARY_CATEGORY, Constants.PRACTICE_QUESTION_SET);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);

        Map<String, Object> questionsMap = new HashMap<>();
        Map<String, Object> questionDetail = new HashMap<>();
        questionDetail.put(Constants.IDENTIFIER, "q1");
        questionsMap.put("q1", questionDetail);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), eq(false), anyString())).thenReturn(questionsMap);
        when(assessUtilServ.filterQuestionMapDetailV2(anyMap(), any())).thenReturn(questionDetail);

        SBApiResponse response = service.readQuestionList(questionListRequestBody("assess-1", Collections.singletonList("q1")), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> questions = (List<?>) response.getResult().get(Constants.QUESTIONS);
        assertEquals(1, questions.size());
    }

    @Test
    void readQuestionList_noExistingUserDataReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.readQuestionList(questionListRequestBody("assess-1", Collections.singletonList("q1")), "token", false);

        assertEquals(Constants.USER_ASSESSMENT_DATA_NOT_PRESENT, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_emptyUserAssessmentDetailReturnsInvalidAssessmentId() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, "{}");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(recordItem));

        SBApiResponse response = service.readQuestionList(questionListRequestBody("assess-1", Collections.singletonList("q1")), "token", false);

        assertEquals(Constants.ASSESSMENT_ID_INVALID, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_mismatchedIdsReturnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);

        Map<String, Object> userAssessmentDetail = new HashMap<>();
        userAssessmentDetail.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Collections.singletonList("different-question"));
        userAssessmentDetail.put(Constants.CHILDREN, Collections.singletonList(section));
        String json = new ObjectMapper().writeValueAsString(userAssessmentDetail);

        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, json);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(recordItem));

        SBApiResponse response = service.readQuestionList(questionListRequestBody("assess-1", Collections.singletonList("q1")), "token", false);

        assertEquals(Constants.THE_QUESTIONS_IDS_PROVIDED_DONT_MATCH, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_matchingIdsSucceeds() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = new HashMap<>();
        hierarchy.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);

        Map<String, Object> userAssessmentDetail = new HashMap<>();
        userAssessmentDetail.put(Constants.PRIMARY_CATEGORY, "Not Practice");
        Map<String, Object> section = new HashMap<>();
        section.put(Constants.CHILD_NODES, Collections.singletonList("q1"));
        userAssessmentDetail.put(Constants.CHILDREN, Collections.singletonList(section));
        String json = new ObjectMapper().writeValueAsString(userAssessmentDetail);

        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.ASSESSMENT_READ_RESPONSE_KEY, json);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(recordItem));

        Map<String, Object> questionsMap = new HashMap<>();
        Map<String, Object> questionDetail = new HashMap<>();
        questionDetail.put(Constants.IDENTIFIER, "q1");
        questionsMap.put("q1", questionDetail);
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), eq(false), anyString())).thenReturn(questionsMap);
        when(assessUtilServ.filterQuestionMapDetailV2(anyMap(), any())).thenReturn(questionDetail);

        SBApiResponse response = service.readQuestionList(questionListRequestBody("assess-1", Collections.singletonList("q1")), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> questions = (List<?>) response.getResult().get(Constants.QUESTIONS);
        assertEquals(1, questions.size());
    }

    @Test
    void readQuestionList_exceptionIsCaughtAndReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString()))
                .thenThrow(new RuntimeException("cache failure"));

        SBApiResponse response = service.readQuestionList(questionListRequestBody("assess-1", Collections.singletonList("q1")), "token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================== processCQFPostPublish ==================

    @Test
    void processCQFPostPublish_updatesExistingEntityWithParsedChoices() {
        Map<String, Object> existingEs = new HashMap<>();
        existingEs.put("already", "present");
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existingEs);

        Map<String, Object> grandChild = new HashMap<>();
        grandChild.put(Constants.CHOICES, "{\"options\":[]}");
        ArrayList<Object> childChildren = new ArrayList<>();
        childChildren.add(grandChild);
        HashMap<String, Object> child = new HashMap<>();
        child.put(Constants.CHILDREN, childChildren);
        ArrayList<Object> children = new ArrayList<>();
        children.add(child);
        Map<String, Object> questionSetData = new HashMap<>();
        questionSetData.put(Constants.CHILDREN, children);

        Map<String, Object> hierarchyResultMap = new HashMap<>();
        hierarchyResultMap.put("QuestionSet", questionSetData);
        Map<String, Object> fetchResultWrapper = new HashMap<>();
        fetchResultWrapper.put(Constants.RESULT, hierarchyResultMap);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(fetchResultWrapper);

        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(org.elasticsearch.rest.RestStatus.OK);

        service.processCQFPostPublish("assess-1");

        verify(indexerService).updateEntity(anyString(), anyString(), anyString(), anyMap());
    }

    @Test
    void processCQFPostPublish_addsNewEntityWhenNotExisting() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());

        HashMap<String, Object> child = new HashMap<>();
        child.put(Constants.CHILDREN, new ArrayList<>());
        ArrayList<Object> children = new ArrayList<>();
        children.add(child);
        Map<String, Object> questionSetData = new HashMap<>();
        questionSetData.put(Constants.CHILDREN, children);

        Map<String, Object> hierarchyResultMap = new HashMap<>();
        hierarchyResultMap.put("QuestionSet", questionSetData);
        Map<String, Object> fetchResultWrapper = new HashMap<>();
        fetchResultWrapper.put(Constants.RESULT, hierarchyResultMap);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(fetchResultWrapper);

        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(org.elasticsearch.rest.RestStatus.CREATED);

        service.processCQFPostPublish("assess-1");

        verify(indexerService).addEntity(anyString(), anyString(), anyString(), anyMap());
    }

    // ================== Additional branch-coverage tests ==================

    @Test
    void readAssessment_levelAndSectionParamsNotPresentAreSkipped() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> detail = assessmentAllDetailPractice();
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(detail);
        // Include a level param and a section param that are absent from the detail/section maps
        // respectively, to exercise the containsKey(...) == false branches in
        // readAssessmentLevelData/readSectionLevelParams.
        when(serverProperties.getAssessmentLevelParams()).thenReturn(Arrays.asList(Constants.PRIMARY_CATEGORY, "missingLevelParam"));
        when(serverProperties.getAssessmentSectionParams()).thenReturn(Arrays.asList(Constants.IDENTIFIER, "missingSectionParam"));

        SBApiResponse response = service.readAssessment("assess-1", "token", false, "content-1", "v1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<?, ?> questionSet = (Map<?, ?>) response.getResult().get(Constants.QUESTION_SET);
        assertEquals(Constants.PRACTICE_QUESTION_SET, questionSet.get(Constants.PRIMARY_CATEGORY));
        assertFalse(questionSet.containsKey("missingLevelParam"));
    }

    @Test
    void submitCQFAssessment_practiceWithNonMatchingSectionIdSkipsScoring() throws IOException {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = hierarchyWithSections(Constants.PRACTICE_QUESTION_SET, Constants.QUESTION_OPTION_WEIGHTAGE);
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);

        Map<String, Object> req = baseSubmitRequest();
        List<Map<String, Object>> children = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        // Deliberately does not match the hierarchy section's identifier ("sec1"), so the inner
        // matching loop in submitCQFAssessment never breaks and userSectionData stays empty.
        section.put(Constants.IDENTIFIER, "different-section");
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(userSubmittedQuestion("q1", "1"));
        section.put(Constants.CHILDREN, questions);
        children.add(section);
        req.put(Constants.CHILDREN, children);

        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", mcqMcaWQuestion("q1", "1", 10, 2));
        when(assessUtilServ.readQListfromCache(anyList(), anyString(), eq(false), anyString())).thenReturn(questionMap);

        SBApiResponse response = service.submitCQFAssessment(req, "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(0.0, (double) response.getResult().get(Constants.OVERALL_ASSESSMENT_SCORE), 0.001);
    }

    @Test
    void submitCQFAssessment_nonWeightageAssessmentTypeSkipsScoringForSection() throws IOException {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> hierarchy = hierarchyWithSections(Constants.PRACTICE_QUESTION_SET, "subjective-type");
        when(assessUtilServ.readAssessmentHierarchyFromCache(anyString(), eq(false), anyString())).thenReturn(hierarchy);

        SBApiResponse response = service.submitCQFAssessment(submitRequestSection("1"), "token", false);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(0.0, (double) response.getResult().get(Constants.OVERALL_ASSESSMENT_SCORE), 0.001);
        verify(assessUtilServ, never()).readQListfromCache(anyList(), anyString(), anyBoolean(), anyString());
    }

    @Test
    void validateCQFAssessment_belowThresholdScoreResultsInFail() {
        Map<String, Object> questionSetDetailsMap = new HashMap<>();
        questionSetDetailsMap.put(Constants.ASSESSMENT_TYPE, Constants.QUESTION_OPTION_WEIGHTAGE);
        questionSetDetailsMap.put(Constants.MINIMUM_PASS_PERCENTAGE, 60);
        questionSetDetailsMap.put(Constants.SECTION_WEIGHTAGE, 100.0);

        List<String> originalQuestionList = Arrays.asList("q1", "q2");
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", mcqMcaWQuestion("q1", "1", 10, 2));
        questionMap.put("q2", mcqMcaWQuestion("q2", "1", 10, 2));

        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(userSubmittedQuestion("q1", "1")); // matches correct option -> full marks
        userQuestionList.add(userSubmittedQuestion("q2", "0")); // does not match -> zero marks, still counted in total

        Map<String, Object> result = service.validateCQFAssessment(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(20, result.get(Constants.TOTAL_MARKS_FOR_SECTION));
        assertEquals(10.0, (double) result.get(Constants.ACHIEVED_MARKS_FOR_SECTION), 0.001);
        assertEquals(Constants.FAIL, result.get(Constants.SECTION_RESULT));
    }

    @Test
    void validateCQFAssessment_questionWithoutQuestionTypeIsTreatedAsBlank() {
        Map<String, Object> questionSetDetailsMap = new HashMap<>();
        questionSetDetailsMap.put(Constants.ASSESSMENT_TYPE, Constants.QUESTION_OPTION_WEIGHTAGE);
        questionSetDetailsMap.put(Constants.MINIMUM_PASS_PERCENTAGE, 0);
        questionSetDetailsMap.put(Constants.SECTION_WEIGHTAGE, 100.0);

        List<String> originalQuestionList = Collections.singletonList("q1");
        Map<String, Object> questionWithoutType = new HashMap<>();
        questionWithoutType.put(Constants.IDENTIFIER, "q1");
        // Deliberately no QUESTION_TYPE key, to exercise the containsKey(QUESTION_TYPE) == false
        // branches in both getOptionWeightages and handleqTypeQuestion.
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", questionWithoutType);

        Map<String, Object> userQuestion = new HashMap<>();
        userQuestion.put(Constants.IDENTIFIER, "q1");
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(userQuestion);

        Map<String, Object> result = service.validateCQFAssessment(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
        assertEquals(Constants.BLANK, userQuestion.get(Constants.RESULT));
    }

    @Test
    void validateCQFAssessment_nonMcqMcaWQuestionTypeSkipsMarkedIndexAndWeightage() {
        Map<String, Object> questionSetDetailsMap = new HashMap<>();
        questionSetDetailsMap.put(Constants.ASSESSMENT_TYPE, Constants.QUESTION_OPTION_WEIGHTAGE);
        questionSetDetailsMap.put(Constants.MINIMUM_PASS_PERCENTAGE, 0);
        questionSetDetailsMap.put(Constants.SECTION_WEIGHTAGE, 100.0);

        List<String> originalQuestionList = Collections.singletonList("q1");
        Map<String, Object> question = new HashMap<>();
        question.put(Constants.IDENTIFIER, "q1");
        // Not MCQ_SCA / MCQ_MCA / MCQ_MCA_W, exercising the switch "default" case in
        // getOptionWeightages and the questionType-mismatch branch in getMarkedIndexForEachQuestion.
        question.put(Constants.QUESTION_TYPE, "subjective");
        Map<String, Object> editorState = new HashMap<>();
        editorState.put(Constants.OPTIONS, new ArrayList<>());
        question.put(Constants.EDITOR_STATE, editorState);
        Map<String, Object> questionMap = new HashMap<>();
        questionMap.put("q1", question);

        Map<String, Object> userQuestion = new HashMap<>();
        userQuestion.put(Constants.IDENTIFIER, "q1");
        userQuestion.put(Constants.QUESTION_TYPE, "subjective");
        Map<String, Object> userEditorState = new HashMap<>();
        List<Map<String, Object>> userOptions = new ArrayList<>();
        Map<String, Object> userOption = new HashMap<>();
        userOption.put(Constants.INDEX, "0");
        userOptions.add(userOption);
        userEditorState.put(Constants.OPTIONS, userOptions);
        userQuestion.put(Constants.EDITOR_STATE, userEditorState);
        List<Map<String, Object>> userQuestionList = new ArrayList<>();
        userQuestionList.add(userQuestion);

        Map<String, Object> result = service.validateCQFAssessment(questionSetDetailsMap, originalQuestionList, userQuestionList, questionMap);

        assertEquals(1, result.get(Constants.BLANK));
    }

    @Test
    void getCQFAssessmentsByIds_exceptionReturnsEmptyMap() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenThrow(new RuntimeException("es failure"));

        Map<String, Object> result = service.getCQFAssessmentsByIds("assess-1");

        assertTrue(result.isEmpty());
    }

    @Test
    void readQuestionList_requestPresentButSearchKeyMissingReturnsEmptyIdentifierError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess-1");
        requestBody.put(Constants.CONTENT_ID_KEY, "content-1");
        requestBody.put(Constants.VERSION_KEY, "v1");
        Map<String, Object> request = new HashMap<>();
        request.put("someOtherKey", "value"); // non-empty, but missing the SEARCH key
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.readQuestionList(requestBody, "token", false);

        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_searchPresentButIdentifierKeyMissingReturnsEmptyIdentifierError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess-1");
        requestBody.put(Constants.CONTENT_ID_KEY, "content-1");
        requestBody.put(Constants.VERSION_KEY, "v1");
        Map<String, Object> searchObj = new HashMap<>();
        searchObj.put("unrelatedKey", "value"); // present and non-empty, but missing Constants.IDENTIFIER
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, searchObj);
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.readQuestionList(requestBody, "token", false);

        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_emptyIdentifierCollectionReturnsEmptyIdentifierError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess-1");
        requestBody.put(Constants.CONTENT_ID_KEY, "content-1");
        requestBody.put(Constants.VERSION_KEY, "v1");
        Map<String, Object> searchObj = new HashMap<>();
        searchObj.put(Constants.IDENTIFIER, new ArrayList<String>());
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.SEARCH, searchObj);
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.readQuestionList(requestBody, "token", false);

        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void readQuestionList_malformedRequestObjectIsCaughtAndTreatedAsEmptyIdentifierList() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.ASSESSMENT_ID_KEY, "assess-1");
        requestBody.put(Constants.CONTENT_ID_KEY, "content-1");
        requestBody.put(Constants.VERSION_KEY, "v1");
        // Not a Map, triggers a ClassCastException inside getQuestionIdList's own try/catch.
        requestBody.put(Constants.REQUEST, "not-a-map");

        SBApiResponse response = service.readQuestionList(requestBody, "token", false);

        assertEquals(Constants.IDENTIFIER_LIST_IS_EMPTY, response.getParams().getErrmsg());
    }

    @Test
    void processCQFPostPublish_malformedChoicesAreCaughtAndEsFailureIsLogged() {
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(new HashMap<>());

        Map<String, Object> grandChild = new HashMap<>();
        // Not valid JSON, triggers objectMapper.readTree(...) to throw, caught internally.
        grandChild.put(Constants.CHOICES, "not-valid-json");
        ArrayList<Object> childChildren = new ArrayList<>();
        childChildren.add(grandChild);
        HashMap<String, Object> child = new HashMap<>();
        child.put(Constants.CHILDREN, childChildren);
        ArrayList<Object> children = new ArrayList<>();
        children.add(child);
        Map<String, Object> questionSetData = new HashMap<>();
        questionSetData.put(Constants.CHILDREN, children);

        Map<String, Object> hierarchyResultMap = new HashMap<>();
        hierarchyResultMap.put("QuestionSet", questionSetData);
        Map<String, Object> fetchResultWrapper = new HashMap<>();
        fetchResultWrapper.put(Constants.RESULT, hierarchyResultMap);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(fetchResultWrapper);

        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(org.elasticsearch.rest.RestStatus.BAD_REQUEST);

        service.processCQFPostPublish("assess-1");

        // Choices remains the original malformed string because the parse failure was caught.
        assertEquals("not-valid-json", grandChild.get(Constants.CHOICES));
        verify(indexerService).addEntity(anyString(), anyString(), anyString(), anyMap());
    }
}
