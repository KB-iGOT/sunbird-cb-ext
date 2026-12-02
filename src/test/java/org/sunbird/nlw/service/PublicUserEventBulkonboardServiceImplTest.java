package org.sunbird.nlw.service;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.core.io.Resource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.storage.service.StorageServiceImpl;

import java.io.File;
import java.io.FileOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PublicUserEventBulkonboardServiceImplTest {

    @Mock
    private StorageServiceImpl storageService;
    @Mock
    private CbExtServerProperties serverConfig;
    @Mock
    private Producer kafkaProducer;
    @Mock
    private CassandraOperation cassandraOperation;
    @Mock
    private AccessTokenValidator accessTokenValidator;

    private PublicUserEventBulkonboardServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new PublicUserEventBulkonboardServiceImpl();
        setField("storageService", storageService);
        setField("serverConfig", serverConfig);
        setField("kafkaProducer", kafkaProducer);
        setField("cassandraOperation", cassandraOperation);
        setField("accessTokenValidator", accessTokenValidator);

        when(serverConfig.getEventBulkOnboardContainerName()).thenReturn("event-container");
        when(serverConfig.getPublicUserEventBulkOnboardTable()).thenReturn("public_user_event_bulkonboard");
        when(serverConfig.getPublicUserEventBulkOnboardTopic()).thenReturn("bulkonboard-topic");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = PublicUserEventBulkonboardServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private List<Map<String, Object>> eventBatchFound() {
        List<Map<String, Object>> list = new ArrayList<>();
        list.add(new HashMap<>());
        return list;
    }

    // ---------- bulkOnboard ----------

    @Test
    void bulkOnboard_emptyFileReturnsInternalServerError() {
        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);

        SBApiResponse response = service.bulkOnboard(file, "event1", "batch1", "false", "false");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkOnboard_invalidExtensionReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenReturn(eventBatchFound());
        MockMultipartFile file = new MockMultipartFile("file", "data.txt", "text/plain", "a,b".getBytes());

        SBApiResponse response = service.bulkOnboard(file, "event1", "batch1", "false", "false");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkOnboard_eventBatchNotFoundReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenReturn(Collections.emptyList());
        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());

        SBApiResponse response = service.bulkOnboard(file, "event1", "batch1", "false", "false");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkOnboard_alreadyInProgressReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenReturn(eventBatchFound());

        List<Map<String, Object>> inProgress = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.STATUS, Constants.STATUS_IN_PROGRESS_UPPERCASE);
        inProgress.add(recordItem);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList())).thenReturn(inProgress);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());

        SBApiResponse response = service.bulkOnboard(file, "event1", "batch1", "false", "false");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("Failed to upload for another request as previous request is in processing state, please try after some time.",
                response.getParams().getErrmsg());
    }

    @Test
    void bulkOnboard_uploadFailureReturnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenReturn(eventBatchFound());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList())).thenReturn(Collections.emptyList());

        SBApiResponse uploadFail = new SBApiResponse();
        uploadFail.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        uploadFail.getParams().setErrmsg("storage down");
        when(storageService.uploadFile(any(), anyString())).thenReturn(uploadFail);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());

        SBApiResponse response = service.bulkOnboard(file, "event1", "batch1", "false", "false");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkOnboard_insertFailureReturnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenReturn(eventBatchFound());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList())).thenReturn(Collections.emptyList());

        SBApiResponse uploadSuccess = new SBApiResponse();
        uploadSuccess.setResponseCode(HttpStatus.OK);
        uploadSuccess.getResult().put(Constants.NAME, "data.csv");
        uploadSuccess.getResult().put(Constants.URL, "http://storage/data.csv");
        when(storageService.uploadFile(any(), anyString())).thenReturn(uploadSuccess);

        SBApiResponse insertFail = new SBApiResponse();
        insertFail.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertFail);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());

        SBApiResponse response = service.bulkOnboard(file, "event1", "batch1", "false", "false");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkOnboard_success() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenReturn(eventBatchFound());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList())).thenReturn(Collections.emptyList());

        SBApiResponse uploadSuccess = new SBApiResponse();
        uploadSuccess.setResponseCode(HttpStatus.OK);
        uploadSuccess.getResult().put(Constants.NAME, "data.csv");
        uploadSuccess.getResult().put(Constants.URL, "http://storage/data.csv");
        when(storageService.uploadFile(any(), anyString())).thenReturn(uploadSuccess);

        SBApiResponse insertSuccess = new SBApiResponse();
        insertSuccess.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertSuccess);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());

        SBApiResponse response = service.bulkOnboard(file, "event1", "batch1", "true", "true");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        assertEquals(true, response.getResult().get(Constants.PUBLIC_CERT));
        assertEquals(true, response.getResult().get(Constants.REISSUE));
        verify(kafkaProducer).push(anyString(), anyMap());
    }

    @Test
    void bulkOnboard_kafkaPushFailureReturnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenReturn(eventBatchFound());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList())).thenReturn(Collections.emptyList());

        SBApiResponse uploadSuccess = new SBApiResponse();
        uploadSuccess.setResponseCode(HttpStatus.OK);
        uploadSuccess.getResult().put(Constants.NAME, "data.csv");
        uploadSuccess.getResult().put(Constants.URL, "http://storage/data.csv");
        when(storageService.uploadFile(any(), anyString())).thenReturn(uploadSuccess);

        SBApiResponse insertSuccess = new SBApiResponse();
        insertSuccess.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertSuccess);
        org.mockito.Mockito.doThrow(new RuntimeException("kafka down")).when(kafkaProducer).push(anyString(), anyMap());

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());

        // Covers the outer exception-handling block of bulkOnboard, reached only when an
        // unchecked exception escapes after validation/upload/insert have all succeeded.
        SBApiResponse response = service.bulkOnboard(file, "event1", "batch1", "false", "false");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkOnboard_exceptionDuringProcessingReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenThrow(new RuntimeException("db down"));

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());

        SBApiResponse response = service.bulkOnboard(file, "event1", "batch1", "false", "false");

        // validateEventDetails catches internally and returns an error message rather than throwing,
        // so this still resolves through the normal validation-failure path.
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- getUserEventBulkOnboardDetails ----------

    @Test
    void getUserEventBulkOnboardDetails_success() {
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenReturn(records);

        SBApiResponse response = service.getUserEventBulkOnboardDetails("event1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getUserEventBulkOnboardDetails_blankEventIdStillSucceeds() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenReturn(Collections.emptyList());

        SBApiResponse response = service.getUserEventBulkOnboardDetails("");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(0, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getUserEventBulkOnboardDetails_exceptionReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.getUserEventBulkOnboardDetails("event1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- downloadFile ----------

    private File localFile;

    @AfterEach
    void cleanupLocalFile() {
        if (localFile != null && localFile.exists()) {
            localFile.delete();
        }
    }

    @Test
    void downloadFile_success() throws Exception {
        String fileName = "dl-success-" + System.nanoTime() + ".csv";
        localFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        localFile.getParentFile().mkdirs();
        try (FileOutputStream fos = new FileOutputStream(localFile)) {
            fos.write("col1,col2\nval1,val2\n".getBytes());
        }

        ResponseEntity<Resource> response = service.downloadFile(fileName);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        verify(storageService).downloadFile(fileName, "event-container");
    }

    @Test
    void downloadFile_deleteFailsLogsWarning() throws Exception {
        String fileName = "dl-lockheld-" + System.nanoTime() + ".csv";
        localFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        localFile.getParentFile().mkdirs();
        try (FileOutputStream fos = new FileOutputStream(localFile)) {
            fos.write("col1,col2\nval1,val2\n".getBytes());
        }

        // Holding an open input stream on the file prevents File.delete() from succeeding on
        // Windows, deterministically exercising the "failed to delete" (!deleted) branch in the
        // downloadFile() finally block, instead of relying on an OS-specific race.
        try (java.io.FileInputStream lock = new java.io.FileInputStream(localFile)) {
            ResponseEntity<Resource> response = service.downloadFile(fileName);
            assertEquals(HttpStatus.OK, response.getStatusCode());
        }
    }

    @Test
    void downloadFile_missingFileReturnsInternalServerError() {
        String fileName = "dl-missing-" + System.nanoTime() + ".csv";

        ResponseEntity<Resource> response = service.downloadFile(fileName);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------- bulkMarkAttendance ----------

    @Test
    void bulkMarkAttendance_invalidTokenReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());
        SBApiResponse response = service.bulkMarkAttendance(file, "event1", "batch1", "false", "false", "bad-token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void bulkMarkAttendance_validTokenDelegatesToBulkOnboard() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any())).thenReturn(eventBatchFound());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList())).thenReturn(Collections.emptyList());

        SBApiResponse uploadSuccess = new SBApiResponse();
        uploadSuccess.setResponseCode(HttpStatus.OK);
        uploadSuccess.getResult().put(Constants.NAME, "data.csv");
        uploadSuccess.getResult().put(Constants.URL, "http://storage/data.csv");
        when(storageService.uploadFile(any(), anyString())).thenReturn(uploadSuccess);

        SBApiResponse insertSuccess = new SBApiResponse();
        insertSuccess.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertSuccess);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());
        SBApiResponse response = service.bulkMarkAttendance(file, "event1", "batch1", "false", "false", "good-token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    // ---------- validateCsvFile ----------

    @Test
    void validateCsvFile_nullFile() {
        assertEquals("File is empty or not provided.", service.validateCsvFile(null));
    }

    @Test
    void validateCsvFile_emptyFile() {
        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        assertEquals("File is empty or not provided.", service.validateCsvFile(file));
    }

    @Test
    void validateCsvFile_nullFileName() {
        // MockMultipartFile normalizes a null originalFilename to "", so a bare Mockito mock
        // is used here to force getOriginalFilename() to genuinely return null.
        org.springframework.web.multipart.MultipartFile file = mock(org.springframework.web.multipart.MultipartFile.class);
        when(file.isEmpty()).thenReturn(false);
        when(file.getOriginalFilename()).thenReturn(null);
        assertEquals("File name is invalid.", service.validateCsvFile(file));
    }

    @Test
    void validateCsvFile_invalidExtension() {
        MockMultipartFile file = new MockMultipartFile("file", "data.txt", "text/plain", "a,b".getBytes());
        assertEquals("Invalid file type. Only CSV files are allowed.", service.validateCsvFile(file));
    }

    @Test
    void validateCsvFile_validCsv() {
        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());
        assertEquals("", service.validateCsvFile(file));
    }
}
