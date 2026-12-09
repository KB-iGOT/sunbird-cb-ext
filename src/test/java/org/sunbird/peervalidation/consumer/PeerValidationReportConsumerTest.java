package org.sunbird.peervalidation.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.common.util.ProjectUtil;
import org.sunbird.storage.service.StorageService;

import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class PeerValidationReportConsumerTest {

    @Mock private CbExtServerProperties serverProperties;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private IndexerService indexerService;
    @Mock private StorageService storageService;

    private final ObjectMapper mapper = new ObjectMapper();

    private PeerValidationReportConsumer consumer;

    private final List<File> createdFilesToClean = new ArrayList<>();

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        consumer = new PeerValidationReportConsumer(serverProperties, mapper, cassandraOperation, indexerService,
                storageService);

        when(serverProperties.getFormMetaDataIndex()).thenReturn("form-meta-index");
        when(serverProperties.getUserFormDataIndexV2()).thenReturn("user-form-index");
        when(serverProperties.getSbEsUserProfileIndex()).thenReturn("user-profile-index");
        when(serverProperties.getSbEsProfileIndexType()).thenReturn("profile");
        when(serverProperties.getPeerValidationReportMaxPeers()).thenReturn(2);
        when(serverProperties.getPeerValidationCloudFolderName()).thenReturn("peer-validation");
        when(serverProperties.getCloudPublicContainerName()).thenReturn("public-container");
        when(serverProperties.getPeerValidationReportTtlSeconds()).thenReturn(600);
    }

    @AfterEach
    void cleanup() {
        for (File file : createdFilesToClean) {
            if (file != null && file.exists()) {
                file.delete();
            }
        }
    }


    @SuppressWarnings("unchecked")
    private List<String> getMessageBuffer() throws Exception {
        Field field = PeerValidationReportConsumer.class.getDeclaredField("messageBuffer");
        field.setAccessible(true);
        return (List<String>) field.get(consumer);
    }

    private Object invokePrivate(String methodName, Class<?>[] paramTypes, Object... args) throws Exception {
        Method method = PeerValidationReportConsumer.class.getDeclaredMethod(methodName, paramTypes);
        method.setAccessible(true);
        return method.invoke(consumer, args);
    }

    private Map<String, Object> validRequestMap(String rootOrgId, String formId, String identifier, String requestedBy) {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ROOT_ORG_ID, rootOrgId);
        requestMap.put(Constants.FORM_ID, formId);
        requestMap.put(Constants.IDENTIFIER, identifier);
        requestMap.put(Constants.REQUESTED_BY_CAMEL, requestedBy);
        return requestMap;
    }

    private SearchResponse emptyResponse() {
        SearchHits hits = mock(SearchHits.class);
        when(hits.getHits()).thenReturn(new SearchHit[0]);
        SearchResponse response = mock(SearchResponse.class);
        when(response.getHits()).thenReturn(hits);
        return response;
    }

    // ---------- processReportDownloadRequest ----------

    @Test
    void processReportDownloadRequest_invalidJson_isCaughtAndRemovedFromBuffer() throws Exception {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic", 0, 0, "key", "not-valid-json");

        consumer.processReportDownloadRequest(consumerRecord);

        assertTrue(getMessageBuffer().isEmpty());
        verifyNoInteractions(cassandraOperation, indexerService, storageService);
    }

    @Test
    void processReportDownloadRequest_recordValueAccessThrows_isCaughtGracefully() {
        @SuppressWarnings("unchecked")
        ConsumerRecord<String, String> consumerRecord = mock(ConsumerRecord.class);
        // topic() is accessed before value() in the production logging call; making it throw
        // exercises the outer catch without also blowing up the catch block's own data.value() call.
        when(consumerRecord.topic()).thenThrow(new RuntimeException("boom"));

        consumer.processReportDownloadRequest(consumerRecord);

        verifyNoInteractions(cassandraOperation, indexerService, storageService);
    }

    @Test
    void processReportDownloadRequest_validMessage_asyncDelegatesToInitiateReportGeneration() throws Exception {
        Map<String, Object> requestMap = validRequestMap("org1", "form1", "id1", "admin1");
        String message = mapper.writeValueAsString(requestMap);
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic", 0, 0, "key", message);

        SearchResponse response = emptyResponse();
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(response);

        consumer.processReportDownloadRequest(consumerRecord);

        // Wait for the whole async pipeline (including the "no questions found" failure path) to
        // finish before this test returns, so it doesn't race with the next test's mock setup.
        verify(cassandraOperation, timeout(3000)).updateRecordWithTTL(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.USER_SURVEY_REPORT), any(), any(), eq(600));
    }

    // ---------- shutdownHook ----------

    @Test
    void shutdownHook_emptyBuffer_doesNothing() {
        consumer.shutdownHook();

        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void shutdownHook_bufferedValidMessage_marksFailedAndClearsBuffer() throws Exception {
        Map<String, Object> requestMap = validRequestMap("org1", "form1", "id1", "admin1");
        getMessageBuffer().add(mapper.writeValueAsString(requestMap));

        consumer.shutdownHook();

        verify(cassandraOperation).updateRecordWithTTL(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT),
                any(), any(), eq(600));
        assertTrue(getMessageBuffer().isEmpty());
    }

    @Test
    void shutdownHook_bufferedMessageMissingFields_skipsCassandraUpdate() throws Exception {
        getMessageBuffer().add(mapper.writeValueAsString(new HashMap<>()));

        consumer.shutdownHook();

        verifyNoInteractions(cassandraOperation);
        assertTrue(getMessageBuffer().isEmpty());
    }

    @Test
    void shutdownHook_bufferedInvalidJson_isCaughtAndContinues() throws Exception {
        getMessageBuffer().add("not-valid-json");

        consumer.shutdownHook();

        verifyNoInteractions(cassandraOperation);
        assertTrue(getMessageBuffer().isEmpty());
    }

    // ---------- initiateReportGeneration ----------

    @Test
    void initiateReportGeneration_missingRequiredFields_returnsEarly() {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ROOT_ORG_ID, "org1");
        // formId, identifier, requestedBy missing

        consumer.initiateReportGeneration(requestMap);

        verifyNoInteractions(indexerService, storageService, cassandraOperation);
    }

    @Test
    void initiateReportGeneration_noQuestionsFound_updatesFailedStatus() throws Exception {
        Map<String, Object> requestMap = validRequestMap("org1", "form1", "id1", "admin1");
        SearchResponse response = emptyResponse();
        when(indexerService.getEsResult(eq("form-meta-index"), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenReturn(response);

        consumer.initiateReportGeneration(requestMap);

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecordWithTTL(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT),
                captor.capture(), anyMap(), eq(600));
        assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
        verifyNoInteractions(storageService);
    }

    @Test
    void initiateReportGeneration_exceptionWhileFetchingQuestions_updatesFailedStatusWithMessage() throws Exception {
        Map<String, Object> requestMap = validRequestMap("org1", "form1", "id1", "admin1");
        when(indexerService.getEsResult(eq("form-meta-index"), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenThrow(new RuntimeException("es cluster unavailable"));

        consumer.initiateReportGeneration(requestMap);

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecordWithTTL(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT),
                captor.capture(), anyMap(), eq(600));
        assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
        assertEquals("es cluster unavailable", captor.getValue().get(Constants.ERROR_MESSAGE_LOWER));
    }

    private SearchResponse questionsResponse() {
        SearchHit questionHit = mock(SearchHit.class);
        when(questionHit.getId()).thenReturn("q1");
        Map<String, Object> questionSrc = new HashMap<>();
        questionSrc.put(Constants.NAME, "Question 1");
        questionSrc.put(Constants.ORDER, 1);
        when(questionHit.getSourceAsMap()).thenReturn(questionSrc);
        SearchHits questionHits = mock(SearchHits.class);
        when(questionHits.getHits()).thenReturn(new SearchHit[]{questionHit});
        when(questionHits.getTotalHits()).thenReturn(1L);
        SearchResponse response = mock(SearchResponse.class);
        when(response.getHits()).thenReturn(questionHits);
        return response;
    }

    private SearchResponse submissionsResponse(Map<String, Object> submission) {
        SearchHit submissionHit = mock(SearchHit.class);
        when(submissionHit.getSourceAsMap()).thenReturn(submission);
        when(submissionHit.getSortValues()).thenReturn(new Object[]{"sortVal"});
        SearchHits submissionHits = mock(SearchHits.class);
        when(submissionHits.getHits()).thenReturn(new SearchHit[]{submissionHit});
        SearchResponse response = mock(SearchResponse.class);
        when(response.getHits()).thenReturn(submissionHits);
        return response;
    }

    private SearchResponse profileResponse(String identifier, String firstName) {
        SearchHit profileHit = mock(SearchHit.class);
        Map<String, Object> profileSrc = new HashMap<>();
        profileSrc.put(Constants.IDENTIFIER, identifier);
        profileSrc.put(Constants.USER_FIRST_NAME, firstName);
        when(profileHit.getSourceAsMap()).thenReturn(profileSrc);
        SearchHits profileHits = mock(SearchHits.class);
        when(profileHits.getHits()).thenReturn(new SearchHit[]{profileHit});
        when(profileHits.getTotalHits()).thenReturn(1L);
        SearchResponse response = mock(SearchResponse.class);
        when(response.getHits()).thenReturn(profileHits);
        return response;
    }

    @Test
    void initiateReportGeneration_happyPath_completesAndUploadsReportWithCorrectCsvContent() throws Exception {
        Map<String, Object> requestMap = validRequestMap("org1", "form1", "id1", "admin1");

        SearchResponse questionsResponse = questionsResponse();
        when(indexerService.getEsResult(eq("form-meta-index"), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenReturn(questionsResponse);

        Map<String, Object> qa = new HashMap<>();
        qa.put(Constants.SUBMISSION_QUESTION_ID, "q1");
        qa.put(Constants.ANSWER, "Answer1");
        Map<String, Object> peer = new HashMap<>();
        peer.put(Constants.PEER_ID, "peer1");
        peer.put(Constants.DESIGNATION, "Manager");
        peer.put(Constants.STATUS, "APPROVED");
        Map<String, Object> submission = new HashMap<>();
        submission.put(Constants.SUBMITTED_BY, "user1");
        submission.put(Constants.ORG_NAME, "OrgA");
        submission.put(Constants.SUBMITTED_DATE, System.currentTimeMillis());
        submission.put(Constants.SUBMISSION_RESPONSES, Collections.singletonList(qa));
        submission.put(Constants.ATTACHMENTS, Arrays.asList("http://x/file.mp4", "http://x/file.pdf"));
        submission.put(Constants.PEER_REVIEWS, Collections.singletonList(peer));
        submission.put(Constants.USER_FULL_NAME, "Fallback Name");

        SearchResponse submissionsResponse = submissionsResponse(submission);
        SearchResponse secondPageEmptyResponse = emptyResponse();
        when(indexerService.getEsResult(eq("user-form-index"), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenReturn(submissionsResponse, secondPageEmptyResponse);

        SearchResponse profileResponse = profileResponse("peer1", "Shared Name");
        when(indexerService.getEsResult(eq("user-profile-index"), anyString(), any(), eq(ProjectUtil.ESIndexType.USER_ES)))
                .thenReturn(profileResponse);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getParams().setStatus(Constants.SUCCESS);
        uploadResponse.getResult().put(Constants.URL, "http://cloud/report.csv");
        uploadResponse.getResult().put(Constants.NAME, "report.csv");
        ArgumentCaptor<File> fileCaptor = ArgumentCaptor.forClass(File.class);
        when(storageService.uploadFile(fileCaptor.capture(), anyString(), anyString())).thenReturn(uploadResponse);

        consumer.initiateReportGeneration(requestMap);

        ArgumentCaptor<Map<String, Object>> updateCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecordWithTTL(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT),
                updateCaptor.capture(), anyMap(), eq(600));
        assertEquals(Constants.COMPLETED_STATUS, updateCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, updateCaptor.getValue().get(Constants.TOTAL_RECORDS_CASSANDRA));
        assertEquals(1, updateCaptor.getValue().get(Constants.SUCCESSFUL_RECORDS_COUNT_CASSANDRA));

        File generatedFile = fileCaptor.getValue();
        createdFilesToClean.add(generatedFile);
        List<String> lines = Files.readAllLines(generatedFile.toPath());
        assertEquals(2, lines.size());
        assertTrue(lines.get(0).startsWith(Constants.CSV_HEADER_FULL_NAME));

        List<org.apache.commons.csv.CSVRecord> records;
        try (org.apache.commons.csv.CSVParser parser = org.apache.commons.csv.CSVFormat.DEFAULT.parse(
                new java.io.StringReader(lines.get(1)))) {
            records = parser.getRecords();
        }
        org.apache.commons.csv.CSVRecord row = records.get(0);
        assertEquals("Shared Name", row.get(0));
        assertEquals("OrgA", row.get(1));
        assertEquals("Answer1", row.get(3));
        assertEquals("http://x/file.mp4", row.get(4));
        assertEquals("http://x/file.pdf", row.get(5));
        assertEquals("Shared Name, Manager", row.get(6));
        assertEquals("APPROVED", row.get(7));
    }

    @Test
    void initiateReportGeneration_uploadFailure_updatesFailedStatus() throws Exception {
        Map<String, Object> requestMap = validRequestMap("org1", "form1", "id1", "admin1");

        SearchResponse questionsResponse = questionsResponse();
        when(indexerService.getEsResult(eq("form-meta-index"), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenReturn(questionsResponse);
        SearchResponse noSubmissionsResponse = emptyResponse();
        when(indexerService.getEsResult(eq("user-form-index"), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenReturn(noSubmissionsResponse);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getParams().setStatus(Constants.FAILED);
        ArgumentCaptor<File> fileCaptor = ArgumentCaptor.forClass(File.class);
        when(storageService.uploadFile(fileCaptor.capture(), anyString(), anyString())).thenReturn(uploadResponse);

        consumer.initiateReportGeneration(requestMap);

        ArgumentCaptor<Map<String, Object>> updateCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecordWithTTL(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT),
                updateCaptor.capture(), anyMap(), eq(600));
        assertEquals(Constants.FAILED_UPPERCASE, updateCaptor.getValue().get(Constants.STATUS));

        if (fileCaptor.getValue() != null) {
            createdFilesToClean.add(fileCaptor.getValue());
        }
    }

    // ---------- private helper coverage via reflection ----------

    @Test
    void bulkFetchUserFirstNames_emptySet_returnsEmptyMapWithoutEsCall() throws Exception {
        Object result = invokePrivate("bulkFetchUserFirstNames", new Class<?>[]{Set.class}, (Set<String>) null);

        assertTrue(((Map<?, ?>) result).isEmpty());
        verifyNoInteractions(indexerService);
    }

    @Test
    void bulkFetchUserFirstNames_esThrows_isCaughtAndReturnsPartialMap() throws Exception {
        Set<String> userIds = new HashSet<>(Collections.singletonList("peer1"));
        when(indexerService.getEsResult(anyString(), anyString(), any(), eq(ProjectUtil.ESIndexType.USER_ES)))
                .thenThrow(new RuntimeException("es down"));

        Object result = invokePrivate("bulkFetchUserFirstNames", new Class<?>[]{Set.class}, userIds);

        assertTrue(((Map<?, ?>) result).isEmpty());
    }

    @Test
    void fetchUserFullName_blankUserId_returnsEmptyString() throws Exception {
        Object result = invokePrivate("fetchUserFullName", new Class<?>[]{String.class}, "");

        assertEquals("", result);
        verifyNoInteractions(indexerService);
    }

    @Test
    void fetchUserFullName_esThrows_isCaughtAndReturnsEmptyString() throws Exception {
        when(indexerService.getEsResult(anyString(), anyString(), any(), eq(ProjectUtil.ESIndexType.USER_ES)))
                .thenThrow(new RuntimeException("es down"));

        Object result = invokePrivate("fetchUserFullName", new Class<?>[]{String.class}, "user1");

        assertEquals("", result);
    }

    @Test
    void getStringValue_listValue_joinsWithCommaSeparator() throws Exception {
        Object result = invokePrivate("getStringValue", new Class<?>[]{Object.class},
                Arrays.asList("a", "b", "c"));

        assertEquals("a, b, c", result);
    }

    @Test
    void getStringValue_nullValue_returnsEmptyString() throws Exception {
        Object result = invokePrivate("getStringValue", new Class<?>[]{Object.class}, new Object[]{null});

        assertEquals("", result);
    }

    @Test
    void countLinesInFile_missingFile_returnsZeroAndLogsError() throws Exception {
        File missing = new File(System.getProperty("java.io.tmpdir"), "does-not-exist-" + System.nanoTime() + ".csv");

        Object result = invokePrivate("countLinesInFile", new Class<?>[]{File.class}, missing);

        assertEquals(0, result);
    }

    // ---------- additional branch coverage ----------

    @Test
    void fetchQuestions_missingAndPresentOrderField_sortsAscendingByOrder() throws Exception {
        SearchHit hitWithoutOrder = mock(SearchHit.class);
        when(hitWithoutOrder.getId()).thenReturn("qNoOrder");
        Map<String, Object> srcWithoutOrder = new HashMap<>();
        srcWithoutOrder.put(Constants.NAME, "No Order Question");
        // ORDER intentionally absent -> exercises the "null order defaults to 0" ternary branch
        when(hitWithoutOrder.getSourceAsMap()).thenReturn(srcWithoutOrder);

        SearchHit hitWithOrder = mock(SearchHit.class);
        when(hitWithOrder.getId()).thenReturn("qOrder10");
        Map<String, Object> srcWithOrder = new HashMap<>();
        srcWithOrder.put(Constants.NAME, "Ordered Question");
        srcWithOrder.put(Constants.ORDER, 10);
        when(hitWithOrder.getSourceAsMap()).thenReturn(srcWithOrder);

        SearchHits hits = mock(SearchHits.class);
        when(hits.getHits()).thenReturn(new SearchHit[]{hitWithOrder, hitWithoutOrder});
        when(hits.getTotalHits()).thenReturn(2L);
        SearchResponse response = mock(SearchResponse.class);
        when(response.getHits()).thenReturn(hits);
        when(indexerService.getEsResult(eq("form-meta-index"), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenReturn(response);

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> questions = (List<Map<String, Object>>) invokePrivate(
                "fetchQuestions", new Class<?>[]{String.class}, "form1");

        assertEquals(2, questions.size());
        assertEquals("qNoOrder", questions.get(0).get(Constants.SUBMISSION_QUESTION_ID));
        assertEquals("qOrder10", questions.get(1).get(Constants.SUBMISSION_QUESTION_ID));
    }

    @Test
    void buildRowValues_submittedDateAsNumericString_parsesTimestampIntoColumn() throws Exception {
        Map<String, Object> submission = new HashMap<>();
        submission.put(Constants.SUBMITTED_DATE, String.valueOf(System.currentTimeMillis()));

        @SuppressWarnings("unchecked")
        List<String> row = (List<String>) invokePrivate("buildRowValues",
                new Class<?>[]{Map.class, List.class, Map.class, Map.class},
                submission, new ArrayList<Map<String, Object>>(), new HashMap<String, Integer>(), new HashMap<String, String>());

        assertTrue(row.get(2).length() > 0);
    }

    @Test
    void buildRowValues_submittedDateAsUnparsableString_isCaughtAndLeavesColumnBlank() throws Exception {
        Map<String, Object> submission = new HashMap<>();
        submission.put(Constants.SUBMITTED_DATE, "not-a-number");

        @SuppressWarnings("unchecked")
        List<String> row = (List<String>) invokePrivate("buildRowValues",
                new Class<?>[]{Map.class, List.class, Map.class, Map.class},
                submission, new ArrayList<Map<String, Object>>(), new HashMap<String, Integer>(), new HashMap<String, String>());

        assertEquals("", row.get(2));
    }

    @Test
    void getStringValue_nonStringNonListObject_usesObjectToString() throws Exception {
        Object result = invokePrivate("getStringValue", new Class<?>[]{Object.class}, Integer.valueOf(42));

        assertEquals("42", result);
    }

    @Test
    void updateCassandraStatus_nonBlankFilePath_includesFilePathInUpdateRecord() throws Exception {
        invokePrivate("updateCassandraStatus",
                new Class<?>[]{String.class, String.class, String.class, String.class, String.class,
                        int.class, int.class, int.class, String.class, String.class, String.class, String.class},
                "org1", "form1", "id1", Constants.COMPLETED_STATUS, null, 1, 1, 0,
                "report.csv", "/path/to/report.csv", "http://artifact", "admin1");

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecordWithTTL(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT),
                captor.capture(), any(), eq(600));
        assertEquals("/path/to/report.csv", captor.getValue().get(Constants.FILE_PATH_LOWER));
    }

    @Test
    void updateCassandraStatus_cassandraThrows_isCaughtGracefully() throws Exception {
        when(cassandraOperation.updateRecordWithTTL(anyString(), anyString(), anyMap(), anyMap(), anyInt()))
                .thenThrow(new RuntimeException("cassandra down"));

        invokePrivate("updateCassandraStatus",
                new Class<?>[]{String.class, String.class, String.class, String.class, String.class,
                        int.class, int.class, int.class, String.class, String.class, String.class, String.class},
                "org1", "form1", "id1", Constants.FAILED_UPPERCASE, "err", 0, 0, 0,
                null, null, null, "admin1");

        verify(cassandraOperation).updateRecordWithTTL(anyString(), anyString(), anyMap(), anyMap(), anyInt());
    }
}
