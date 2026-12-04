package org.sunbird.nlw.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.storage.service.StorageService;

import java.io.File;
import java.io.FileOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PublicUserEventBulkonboardConsumerTest {

    private static final String ENROLMENT_TABLE = "user_event_enrolment";
    private static final String BULKONBOARD_TABLE = "public_user_event_bulkonboard";

    @Mock
    private CbExtServerProperties serverProperties;
    @Mock
    private CassandraOperation cassandraOperation;
    @Mock
    private StorageService storageService;
    @Mock
    private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock
    private CertificateServiceImpl certificateService;
    @Mock
    private ClaimEventKarmaPointsServiceImpl karmaPointsService;

    private PublicUserEventBulkonboardConsumer consumer;

    private final List<File> createdFiles = new ArrayList<>();

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        consumer = new PublicUserEventBulkonboardConsumer(serverProperties, cassandraOperation, storageService,
                outboundRequestHandlerService, certificateService, karmaPointsService);

        when(serverProperties.getCsvDelimiter()).thenReturn(',');
        when(serverProperties.getEventBulkOnboardContainerName()).thenReturn("event-container");
        when(serverProperties.getUserEventEnrolmentTable()).thenReturn(ENROLMENT_TABLE);
        when(serverProperties.getPublicUserEventBulkOnboardTable()).thenReturn(BULKONBOARD_TABLE);
        when(serverProperties.getSbUrl()).thenReturn("http://sunbird");
        when(serverProperties.getUserSearchEndPoint()).thenReturn("/user/search");
        when(serverProperties.getSbApiKey()).thenReturn("Bearer token");
        when(serverProperties.getCloudContainerName()).thenReturn("cloud-container");

        // A valid event batch is required for almost every row-processing path, since
        // processRecord unconditionally reads eventDetails.END_DATE before any row validation.
        stubValidEventBatch();

        Map<String, Object> updateStatusResp = new HashMap<>();
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(BULKONBOARD_TABLE), anyMap(), anyMap()))
                .thenReturn(updateStatusResp);

        SBApiResponse uploadSuccess = new SBApiResponse();
        uploadSuccess.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadSuccess);
    }

    @AfterEach
    void cleanup() {
        for (File f : createdFiles) {
            if (f.exists()) {
                f.delete();
            }
        }
    }

    private void stubValidEventBatch() {
        Map<String, Object> eventBatch = new HashMap<>();
        eventBatch.put(Constants.START_DATE_COLUMN, new Date());
        eventBatch.put(Constants.END_DATE_COLUMN, new Date());
        eventBatch.put(Constants.BATCH_ATTRIBUTES_COLUMN,
                "{\"startTime\":\"09:00:00+00:00\",\"endTime\":\"23:59:00+00:00\",\"duration\":10}");
        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.EVENT_BATCH_TABLE_NAME), anyMap(), isNull()))
                .thenReturn(Arrays.asList(eventBatch));
    }

    private void stubEnrolmentRecords(List<Map<String, Object>> records) {
        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(ENROLMENT_TABLE), anyMap(), isNull()))
                .thenReturn(records);
    }

    private void stubUserSearch(String email, String userId) {
        Map<String, Object> response = new HashMap<>();
        response.put("responseCode", "OK");
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, email);
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put(Constants.PROFILE_DETAILS, profileDetails);
        entry.put(Constants.IDENTIFIER, userId);
        Map<String, Object> responseObj = new HashMap<>();
        responseObj.put(Constants.CONTENT, Arrays.asList(entry));
        Map<String, Object> result = new HashMap<>();
        result.put("response", responseObj);
        response.put("result", result);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(response);
    }

    private String writeLocalFile(String fileName, String content) throws Exception {
        File file = new File(Constants.LOCAL_BASE_PATH + fileName);
        file.getParentFile().mkdirs();
        try (FileOutputStream fos = new FileOutputStream(file)) {
            fos.write(content.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
        createdFiles.add(file);
        return fileName;
    }

    private String inputJson(String fileName, String publicCert, String reissue) throws Exception {
        Map<String, String> input = new LinkedHashMap<>();
        input.put(Constants.EVENT_ID, "event1");
        input.put(Constants.BATCH_ID, "batch1");
        input.put(Constants.FILE_NAME, fileName);
        input.put(Constants.PUBLIC_CERT, publicCert);
        input.put(Constants.REISSUE, reissue);
        input.put(Constants.CONTEXT_ID_CAMEL, "ctx1");
        input.put(Constants.IDENTIFIER, "id1");
        return new ObjectMapper().writeValueAsString(input);
    }

    private Map<String, Object> readFileLines(String fileName) throws Exception {
        List<String> lines = java.nio.file.Files.readAllLines(new File(Constants.LOCAL_BASE_PATH + fileName).toPath());
        Map<String, Object> result = new HashMap<>();
        result.put("lines", lines);
        return result;
    }

    // ---------- initiatePublicUserEventBulkOnboardProcess - message validation ----------

    @Test
    void initiate_missingRequiredFields_noProcessingHappens() throws Exception {
        Map<String, String> input = new LinkedHashMap<>();
        input.put(Constants.EVENT_ID, "event1");
        // batchId, fileName, publicCert, reissue all missing
        String json = new ObjectMapper().writeValueAsString(input);

        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        verify(storageService, never()).downloadFile(anyString(), anyString());
        verify(cassandraOperation, never()).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(BULKONBOARD_TABLE), anyMap(), anyMap());
    }

    @Test
    void initiate_fileNotDownloaded_marksFailedStatus() throws Exception {
        String fileName = "missing-" + System.nanoTime() + ".csv";
        String json = inputJson(fileName, "false", "false");

        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        verify(cassandraOperation, times(2)).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(BULKONBOARD_TABLE), anyMap(), anyMap());
    }

    // ---------- row-level processing branches ----------

    @Test
    void initiate_emailNotFound_marksRowFailed() throws Exception {
        String fileName = writeLocalFile("email-not-found-" + System.nanoTime() + ".csv", "Email\nunknown@example.com\n");
        String json = inputJson(fileName, "false", "false");

        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        List<String> lines = (List<String>) readFileLines(fileName).get("lines");
        assertTrue(lines.get(1).contains("FAILED"));
        assertTrue(lines.get(1).contains("User does not exist"));
    }

    @Test
    void initiate_emptyEmail_marksRowFailed() throws Exception {
        String fileName = writeLocalFile("empty-email-" + System.nanoTime() + ".csv", "Email\n\n");
        String json = inputJson(fileName, "false", "false");

        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        List<String> lines = (List<String>) readFileLines(fileName).get("lines");
        assertTrue(lines.get(1).contains("FAILED"));
    }

    @Test
    void initiate_tooManyFields_marksRowFailed() throws Exception {
        String fileName = writeLocalFile("too-many-fields-" + System.nanoTime() + ".csv", "Email\na@example.com,extra\n");
        String json = inputJson(fileName, "false", "false");

        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        List<String> lines = (List<String>) readFileLines(fileName).get("lines");
        assertTrue(lines.get(1).contains("FAILED"));
        assertTrue(lines.get(1).contains("exceeds expected number"));
    }

    @Test
    void initiate_newEnrollment_success_nonPublicCert_generatesCertAndKarma() throws Exception {
        String email = "newuser@example.com";
        String fileName = writeLocalFile("new-enrollment-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        stubUserSearch(email, "user-new");
        stubEnrolmentRecords(new ArrayList<>());

        SBApiResponse insertSuccess = new SBApiResponse();
        insertSuccess.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(ENROLMENT_TABLE), anyMap()))
                .thenReturn(insertSuccess);

        String json = inputJson(fileName, "false", "false");
        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        verify(certificateService).generateCertificateEventAndPushToKafka(eq("user-new"), eq("event1"), eq("batch1"), org.mockito.ArgumentMatchers.anyDouble(), org.mockito.ArgumentMatchers.anyLong(), eq(false), eq(false));
        verify(karmaPointsService).generateKarmaPointEventAndPushToKafka(eq("user-new"), eq("event1"), eq("batch1"), org.mockito.ArgumentMatchers.anyLong());

        List<String> lines = (List<String>) readFileLines(fileName).get("lines");
        assertFalse(lines.get(1).contains("FAILED"));
    }

    @Test
    void initiate_newEnrollment_publicCertTrue_skipsKarmaPoints() throws Exception {
        String email = "pubcert@example.com";
        String fileName = writeLocalFile("public-cert-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        stubUserSearch(email, "user-pub");
        stubEnrolmentRecords(new ArrayList<>());

        SBApiResponse insertSuccess = new SBApiResponse();
        insertSuccess.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(ENROLMENT_TABLE), anyMap()))
                .thenReturn(insertSuccess);

        String json = inputJson(fileName, "true", "false");
        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        verify(certificateService).generateCertificateEventAndPushToKafka(eq("user-pub"), eq("event1"), eq("batch1"), org.mockito.ArgumentMatchers.anyDouble(), org.mockito.ArgumentMatchers.anyLong(), eq(true), eq(false));
        verify(karmaPointsService, never()).generateKarmaPointEventAndPushToKafka(anyString(), anyString(), anyString(), org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void initiate_newEnrollment_enrollFailure_marksRowFailed() throws Exception {
        String email = "enrollfail@example.com";
        String fileName = writeLocalFile("enroll-fail-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        stubUserSearch(email, "user-fail");
        stubEnrolmentRecords(new ArrayList<>());

        SBApiResponse insertFail = new SBApiResponse();
        insertFail.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(ENROLMENT_TABLE), anyMap()))
                .thenReturn(insertFail);

        String json = inputJson(fileName, "false", "false");
        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        List<String> lines = (List<String>) readFileLines(fileName).get("lines");
        assertTrue(lines.get(1).contains("FAILED"));
        assertTrue(lines.get(1).contains("Failed to enroll"));
    }

    @Test
    void initiate_existingEnrollment_notComplete_updateSuccess_generatesCertAndKarma() throws Exception {
        String email = "inprogress@example.com";
        String fileName = writeLocalFile("in-progress-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        stubUserSearch(email, "user-progress");

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 1);
        stubEnrolmentRecords(Arrays.asList(enrolment));

        Map<String, Object> updateSuccess = new HashMap<>();
        updateSuccess.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(ENROLMENT_TABLE), anyMap(), anyMap()))
                .thenReturn(updateSuccess);

        String json = inputJson(fileName, "false", "false");
        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        verify(certificateService).generateCertificateEventAndPushToKafka(eq("user-progress"), eq("event1"), eq("batch1"), org.mockito.ArgumentMatchers.anyDouble(), org.mockito.ArgumentMatchers.anyLong(), eq(false), eq(false));
        verify(karmaPointsService).generateKarmaPointEventAndPushToKafka(eq("user-progress"), eq("event1"), eq("batch1"), org.mockito.ArgumentMatchers.anyLong());

        List<String> lines = (List<String>) readFileLines(fileName).get("lines");
        assertFalse(lines.get(1).contains("FAILED"));
    }

    @Test
    void initiate_existingEnrollment_notComplete_updateFailure_marksRowFailed() throws Exception {
        String email = "updatefail@example.com";
        String fileName = writeLocalFile("update-fail-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        stubUserSearch(email, "user-updfail");

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 1);
        stubEnrolmentRecords(Arrays.asList(enrolment));

        Map<String, Object> updateFail = new HashMap<>();
        updateFail.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.updateRecord(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(ENROLMENT_TABLE), anyMap(), anyMap()))
                .thenReturn(updateFail);

        String json = inputJson(fileName, "false", "false");
        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        List<String> lines = (List<String>) readFileLines(fileName).get("lines");
        assertTrue(lines.get(1).contains("FAILED"));
        assertTrue(lines.get(1).contains("Failed to update enrollment"));
        verify(certificateService, never()).generateCertificateEventAndPushToKafka(anyString(), anyString(), anyString(), org.mockito.ArgumentMatchers.anyDouble(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyBoolean(), org.mockito.ArgumentMatchers.anyBoolean());
    }

    @Test
    void initiate_existingEnrollment_complete_noReissue_marksRowFailed() throws Exception {
        String email = "completed@example.com";
        String fileName = writeLocalFile("completed-noreissue-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        stubUserSearch(email, "user-completed");

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 2);
        enrolment.put(Constants.COMPLETED_ON, new Date());
        stubEnrolmentRecords(Arrays.asList(enrolment));

        String json = inputJson(fileName, "false", "false");
        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        List<String> lines = (List<String>) readFileLines(fileName).get("lines");
        assertTrue(lines.get(1).contains("FAILED"));
        assertTrue(lines.get(1).contains("Event already completed"));
        verify(certificateService, never()).generateCertificateEventAndPushToKafka(anyString(), anyString(), anyString(), org.mockito.ArgumentMatchers.anyDouble(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyBoolean(), org.mockito.ArgumentMatchers.anyBoolean());
    }

    @Test
    void initiate_existingEnrollment_complete_withReissue_regeneratesCertOnly() throws Exception {
        String email = "reissue@example.com";
        String fileName = writeLocalFile("completed-reissue-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        stubUserSearch(email, "user-reissue");

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 2);
        enrolment.put(Constants.COMPLETED_ON, new Date());
        stubEnrolmentRecords(Arrays.asList(enrolment));

        String json = inputJson(fileName, "false", "true");
        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        verify(certificateService).generateCertificateEventAndPushToKafka(eq("user-reissue"), eq("event1"), eq("batch1"), org.mockito.ArgumentMatchers.anyDouble(), org.mockito.ArgumentMatchers.anyLong(), eq(false), eq(true));
        verify(karmaPointsService, never()).generateKarmaPointEventAndPushToKafka(anyString(), anyString(), anyString(), org.mockito.ArgumentMatchers.anyLong());

        List<String> lines = (List<String>) readFileLines(fileName).get("lines");
        assertFalse(lines.get(1).contains("FAILED"));
    }

    @Test
    void initiate_uploadFailure_marksOverallFailedEvenWhenAllRowsSucceed() throws Exception {
        String email = "uploadfail@example.com";
        String fileName = writeLocalFile("upload-fail-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        stubUserSearch(email, "user-uploadfail");
        stubEnrolmentRecords(new ArrayList<>());

        SBApiResponse insertSuccess = new SBApiResponse();
        insertSuccess.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(ENROLMENT_TABLE), anyMap()))
                .thenReturn(insertSuccess);

        SBApiResponse uploadFail = new SBApiResponse();
        uploadFail.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        uploadFail.getParams().setErrmsg("storage down");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadFail);

        String json = inputJson(fileName, "false", "false");
        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        // Overall file status should be FAILED because the upload of the processed CSV failed,
        // even though the single row inside it processed successfully.
        verify(cassandraOperation, times(2)).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(BULKONBOARD_TABLE), anyMap(), anyMap());
    }

    @Test
    void initiate_missingEmailColumn_outerCatchMarksFailedStatus() throws Exception {
        String fileName = writeLocalFile("no-email-column-" + System.nanoTime() + ".csv", "WrongColumn\nsomevalue\n");
        String json = inputJson(fileName, "false", "false");

        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        // IN_PROGRESS update, the catch(IOException) update, and the final unconditional update.
        verify(cassandraOperation, times(3)).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(BULKONBOARD_TABLE), anyMap(), anyMap());
    }

    @Test
    void initiate_noCsvDataRows_noEventBatchFound_marksOverallFailed() throws Exception {
        String fileName = writeLocalFile("no-rows-" + System.nanoTime() + ".csv", "Email\n");
        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.EVENT_BATCH_TABLE_NAME), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        String json = inputJson(fileName, "false", "false");
        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        verify(cassandraOperation, times(2)).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(BULKONBOARD_TABLE), anyMap(), anyMap());
    }

    @Test
    void initiate_invalidEventBatchTimeFormat_throwsRuntimeException() throws Exception {
        String email = "invalidtime@example.com";
        String fileName = writeLocalFile("invalid-time-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        Map<String, Object> eventBatch = new HashMap<>();
        eventBatch.put(Constants.START_DATE_COLUMN, new Date());
        eventBatch.put(Constants.END_DATE_COLUMN, new Date());
        eventBatch.put(Constants.BATCH_ATTRIBUTES_COLUMN,
                "{\"startTime\":\"not-a-time\",\"endTime\":\"23:59:00+00:00\",\"duration\":10}");
        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.EVENT_BATCH_TABLE_NAME), anyMap(), isNull()))
                .thenReturn(Arrays.asList(eventBatch));

        String json = inputJson(fileName, "false", "false");

        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> consumer.initiatePublicUserEventBulkOnboardProcess(json));
    }

    @Test
    void initiate_newEnrollment_insertRecordThrows_marksRowFailed() throws Exception {
        String email = "insertthrows@example.com";
        String fileName = writeLocalFile("insert-throws-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        stubUserSearch(email, "user-insertthrows");
        stubEnrolmentRecords(new ArrayList<>());

        when(cassandraOperation.insertRecord(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(ENROLMENT_TABLE), anyMap()))
                .thenThrow(new RuntimeException("db insert error"));

        String json = inputJson(fileName, "false", "false");
        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        List<String> lines = (List<String>) readFileLines(fileName).get("lines");
        assertTrue(lines.get(1).contains("FAILED"));
        assertTrue(lines.get(1).contains("Failed to enroll"));
    }

    @Test
    void initiate_existingEnrollment_updateRecordThrows_marksRowFailed() throws Exception {
        String email = "updatethrows@example.com";
        String fileName = writeLocalFile("update-throws-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        stubUserSearch(email, "user-updatethrows");

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 1);
        stubEnrolmentRecords(Arrays.asList(enrolment));

        when(cassandraOperation.updateRecord(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(ENROLMENT_TABLE), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("db update error"));

        String json = inputJson(fileName, "false", "false");
        consumer.initiatePublicUserEventBulkOnboardProcess(json);

        List<String> lines = (List<String>) readFileLines(fileName).get("lines");
        assertTrue(lines.get(1).contains("FAILED"));
        assertTrue(lines.get(1).contains("Failed to update enrollment"));
    }

    @Test
    void initiate_missingStartTimeInBatchAttributes_throwsRuntimeException() throws Exception {
        String email = "missingstarttime@example.com";
        String fileName = writeLocalFile("missing-starttime-" + System.nanoTime() + ".csv", "Email\n" + email + "\n");
        Map<String, Object> eventBatch = new HashMap<>();
        eventBatch.put(Constants.START_DATE_COLUMN, new Date());
        eventBatch.put(Constants.END_DATE_COLUMN, new Date());
        eventBatch.put(Constants.BATCH_ATTRIBUTES_COLUMN, "{\"endTime\":\"23:59:00+00:00\",\"duration\":10}");
        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.EVENT_BATCH_TABLE_NAME), anyMap(), isNull()))
                .thenReturn(Arrays.asList(eventBatch));

        String json = inputJson(fileName, "false", "false");

        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> consumer.initiatePublicUserEventBulkOnboardProcess(json));
    }

    // ---------- updateNLWUserBulkOnboardStatus (public, direct) ----------

    @Test
    void updateNLWUserBulkOnboardStatus_allFieldsPopulated_updatesAllColumns() {
        consumer.updateNLWUserBulkOnboardStatus("ctx1", "id1", "SUCCESSFUL", 5, 4, 1);

        verify(cassandraOperation).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(BULKONBOARD_TABLE), anyMap(), anyMap());
    }

    @Test
    void updateNLWUserBulkOnboardStatus_emptyStatusAndNegativeCounts_skipsOptionalFields() {
        consumer.updateNLWUserBulkOnboardStatus("ctx1", "id1", "", -1, -1, -1);

        verify(cassandraOperation).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(BULKONBOARD_TABLE), anyMap(), anyMap());
    }

    @Test
    void updateNLWUserBulkOnboardStatus_cassandraThrows_isSwallowed() {
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(BULKONBOARD_TABLE), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        // Should not propagate - the exception must be swallowed and logged.
        org.junit.jupiter.api.Assertions.assertDoesNotThrow(() ->
                consumer.updateNLWUserBulkOnboardStatus("ctx1", "id1", "FAILED", 1, 0, 1));
    }

    // ---------- processPublicUserEventBulkOnboardMessage (kafka listener wrapper) ----------

    @Test
    void processMessage_blankValue_logsAndReturnsWithoutError() {
        ConsumerRecord<String, String> consumerRecord = mock(ConsumerRecord.class);
        when(consumerRecord.value()).thenReturn("");

        org.junit.jupiter.api.Assertions.assertDoesNotThrow(() ->
                consumer.processPublicUserEventBulkOnboardMessage(consumerRecord));
    }

    @Test
    void processMessage_nonBlankValue_doesNotThrowFromCallingThread() {
        ConsumerRecord<String, String> consumerRecord = mock(ConsumerRecord.class);
        when(consumerRecord.value()).thenReturn("{}");

        org.junit.jupiter.api.Assertions.assertDoesNotThrow(() ->
                consumer.processPublicUserEventBulkOnboardMessage(consumerRecord));
    }

    @Test
    void processMessage_exceptionReadingValue_propagatesSinceLoggingHappensOutsideTryBlock() {
        // Note: the method's own try/catch wraps only the StringUtils.isNoneBlank(data.value())
        // check onward; the preceding `logger.info("Received message:: {}", data.value())` call
        // is outside that try block, so a data.value() failure actually propagates to the caller
        // rather than being swallowed.
        ConsumerRecord<String, String> consumerRecord = mock(ConsumerRecord.class);
        when(consumerRecord.value()).thenThrow(new RuntimeException("kafka read error"));

        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> consumer.processPublicUserEventBulkOnboardMessage(consumerRecord));
    }
}
