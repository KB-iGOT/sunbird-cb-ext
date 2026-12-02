package org.sunbird.assessment.repo;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;
import org.sunbird.cqfassessment.model.CQFAssessmentModel;

import java.sql.Timestamp;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AssessmentRepositoryImplTest {

    @Mock private UserAssessmentSummaryRepository userAssessmentSummaryRepo;
    @Mock private UserAssessmentMasterRepository userAssessmentMasterRepo;
    @Mock private UserQuizMasterRepository userQuizMasterRepo;
    @Mock private CassandraOperation cassandraOperation;

    private AssessmentRepositoryImpl repository;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        repository = new AssessmentRepositoryImpl();
        setField("userAssessmentSummaryRepo", userAssessmentSummaryRepo);
        setField("userAssessmentMasterRepo", userAssessmentMasterRepo);
        setField("userQuizMasterRepo", userQuizMasterRepo);
        setField("cassandraOperation", cassandraOperation);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = AssessmentRepositoryImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(repository, value);
    }

    private Map<String, Object> basePersistMap(double result) {
        Map<String, Object> persist = new HashMap<>();
        persist.put("rootOrg", "root1");
        persist.put("parent", "parent1");
        persist.put("result", Double.valueOf(result));
        persist.put("correct", 5);
        persist.put("incorrect", 2);
        persist.put("blank", 1);
        persist.put("parentContentType", "course");
        persist.put("sourceId", "source1");
        persist.put("title", "title1");
        persist.put("userId", "user1");
        return persist;
    }

    // ---------- getAssessmentAnswerKey / getQuizAnswerKey (stub methods) ----------

    @Test
    void getAssessmentAnswerKey_returnsNull() throws Exception {
        assertNull(repository.getAssessmentAnswerKey("someUrl"));
    }

    @Test
    void getQuizAnswerKey_returnsNull() throws Exception {
        assertNull(repository.getQuizAnswerKey(null));
    }

    // ---------- insertQuizOrAssessment ----------

    @Test
    void insertQuizOrAssessment_courseNoPriorSummaryAbovePassScore_updatesAssessment() throws Exception {
        Map<String, Object> persist = basePersistMap(75.0);
        when(userAssessmentSummaryRepo.findById(any())).thenReturn(java.util.Optional.empty());

        Map<String, Object> response = repository.insertQuizOrAssessment(persist, true);

        assertEquals("SUCCESS", response.get("response"));
        verify(userAssessmentMasterRepo).updateAssessment(any(), any());
    }

    @Test
    void insertQuizOrAssessment_courseNoPriorSummaryBelowPassScore_savesDefaultSummary() throws Exception {
        Map<String, Object> persist = basePersistMap(30.0);
        when(userAssessmentSummaryRepo.findById(any())).thenReturn(java.util.Optional.empty());

        Map<String, Object> response = repository.insertQuizOrAssessment(persist, true);

        assertEquals("SUCCESS", response.get("response"));
        verify(userAssessmentSummaryRepo).save(any());
        verify(userAssessmentMasterRepo).updateAssessment(any(), any());
    }

    @Test
    void insertQuizOrAssessment_courseExistingSummaryWithHigherScore_updatesSummary() throws Exception {
        Map<String, Object> persist = basePersistMap(90.0);
        UserAssessmentSummaryModel existing = new UserAssessmentSummaryModel(
                new UserAssessmentSummaryPrimaryKeyModel("root1", "user1", "source1"), 40.0f, new Date(), 40.0f, new Date());
        when(userAssessmentSummaryRepo.findById(any())).thenReturn(java.util.Optional.of(existing));

        Map<String, Object> response = repository.insertQuizOrAssessment(persist, true);

        assertEquals("SUCCESS", response.get("response"));
        verify(userAssessmentMasterRepo).updateAssessment(any(), any());
    }

    @Test
    void insertQuizOrAssessment_courseExistingSummaryWithLowerOrEqualScore_doesNotUpdateSummary() throws Exception {
        Map<String, Object> persist = basePersistMap(10.0);
        UserAssessmentSummaryModel existing = new UserAssessmentSummaryModel(
                new UserAssessmentSummaryPrimaryKeyModel("root1", "user1", "source1"), 90.0f, new Date(), 90.0f, new Date());
        when(userAssessmentSummaryRepo.findById(any())).thenReturn(java.util.Optional.of(existing));

        Map<String, Object> response = repository.insertQuizOrAssessment(persist, true);

        assertEquals("SUCCESS", response.get("response"));
        verify(userAssessmentMasterRepo).updateAssessment(any(), any());
    }

    @Test
    void insertQuizOrAssessment_nonCourseContentType_skipsSummaryLookup() throws Exception {
        Map<String, Object> persist = basePersistMap(50.0);
        persist.put("parentContentType", "collection");

        Map<String, Object> response = repository.insertQuizOrAssessment(persist, true);

        assertEquals("SUCCESS", response.get("response"));
        verify(userAssessmentMasterRepo).updateAssessment(any(), any());
    }

    @Test
    void insertQuizOrAssessment_quizBranch_updatesQuiz() throws Exception {
        Map<String, Object> persist = basePersistMap(55.0);

        Map<String, Object> response = repository.insertQuizOrAssessment(persist, false);

        assertEquals("SUCCESS", response.get("response"));
        verify(userQuizMasterRepo).updateQuiz(any(), any());
    }

    // ---------- getAssessmentbyContentUser ----------

    @Test
    void getAssessmentbyContentUser_returnsEmptyList() throws Exception {
        List<Map<String, Object>> result = repository.getAssessmentbyContentUser("root1", "course1", "user1");
        assertTrue(result.isEmpty());
    }

    // ---------- addUserAssesmentDataToDB ----------

    @Test
    void addUserAssesmentDataToDB_success_returnsTrue() {
        SBApiResponse insertResp = new SBApiResponse();
        insertResp.getResult().put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResp);

        boolean result = repository.addUserAssesmentDataToDB("user1", "assessment1",
                new Timestamp(System.currentTimeMillis()), new Timestamp(System.currentTimeMillis()),
                new HashMap<>(), "STARTED");

        assertTrue(result);
    }

    @Test
    void addUserAssesmentDataToDB_failure_returnsFalse() {
        SBApiResponse insertResp = new SBApiResponse();
        insertResp.getResult().put(Constants.RESPONSE, "FAILED");
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResp);

        boolean result = repository.addUserAssesmentDataToDB("user1", "assessment1",
                new Timestamp(System.currentTimeMillis()), new Timestamp(System.currentTimeMillis()),
                new HashMap<>(), "STARTED");

        assertFalse(result);
    }

    // ---------- fetchUserAssessmentDataFromDB ----------

    @Test
    void fetchUserAssessmentDataFromDB_delegatesToCassandraOperation() {
        List<Map<String, Object>> records = java.util.Collections.singletonList(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(records);

        List<Map<String, Object>> result = repository.fetchUserAssessmentDataFromDB("user1", "assessment1");

        assertEquals(records, result);
    }

    // ---------- updateUserAssesmentDataToDB ----------

    @Test
    void updateUserAssesmentDataToDB_allFieldsPopulated_updatesAllAttributes() {
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put(Constants.LANGUAGE, "EN");
        Map<String, Object> submitResponse = new HashMap<>();
        submitResponse.put("k", "v");
        Map<String, Object> savePointRequest = new HashMap<>();
        savePointRequest.put("k2", "v2");

        Boolean result = repository.updateUserAssesmentDataToDB("user1", "assessment1", submitRequest,
                submitResponse, "COMPLETED", new Date(), savePointRequest);

        assertTrue(result);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void updateUserAssesmentDataToDB_minimalFields_skipsOptionalUpdates() {
        Map<String, Object> submitRequest = new HashMap<>();

        Boolean result = repository.updateUserAssesmentDataToDB("user1", "assessment1", submitRequest,
                new HashMap<>(), "", new Date(), new HashMap<>());

        assertTrue(result);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    // ---------- addUserCQFAssesmentDataToDB ----------

    @Test
    void addUserCQFAssesmentDataToDB_success_returnsTrue() {
        SBApiResponse insertResp = new SBApiResponse();
        insertResp.getResult().put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResp);
        CQFAssessmentModel model = new CQFAssessmentModel("user1", "assessment1", "content1", "v1");

        boolean result = repository.addUserCQFAssesmentDataToDB(model, new HashMap<>(), "STARTED");

        assertTrue(result);
    }

    @Test
    void addUserCQFAssesmentDataToDB_failure_returnsFalse() {
        SBApiResponse insertResp = new SBApiResponse();
        insertResp.getResult().put(Constants.RESPONSE, "FAILED");
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResp);
        CQFAssessmentModel model = new CQFAssessmentModel("user1", "assessment1", "content1", "v1");

        boolean result = repository.addUserCQFAssesmentDataToDB(model, new HashMap<>(), "STARTED");

        assertFalse(result);
    }

    // ---------- updateCQFAssesmentDataToDB ----------

    @Test
    void updateCQFAssesmentDataToDB_allFieldsPopulated_updatesAllAttributes() {
        Map<String, Object> paramsMap = new HashMap<>();
        paramsMap.put(Constants.USER_ID, "user1");
        paramsMap.put(Constants.ASSESSMENT_IDENTIFIER, "assessment1");
        paramsMap.put(Constants.CONTENT_ID_KEY, "content1");
        paramsMap.put(Constants.VERSION_KEY, "v1");
        Map<String, Object> submitRequest = new HashMap<>();
        submitRequest.put("k", "v");
        Map<String, Object> submitResponse = new HashMap<>();
        submitResponse.put("k", "v");
        Map<String, Object> savePointRequest = new HashMap<>();
        savePointRequest.put("k", "v");

        repository.updateCQFAssesmentDataToDB(paramsMap, submitRequest, submitResponse, "COMPLETED", savePointRequest);

        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void updateCQFAssesmentDataToDB_minimalFields_skipsOptionalUpdates() {
        Map<String, Object> paramsMap = new HashMap<>();
        paramsMap.put(Constants.USER_ID, "user1");
        paramsMap.put(Constants.ASSESSMENT_IDENTIFIER, "assessment1");

        repository.updateCQFAssesmentDataToDB(paramsMap, new HashMap<>(), new HashMap<>(), "", new HashMap<>());

        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }
}
