package org.sunbird.calendar.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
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
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CalendarBulkUploadServiceImplTest {

    @Mock private StorageServiceImpl storageService;
    @Mock private Producer kafkaProducer;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private CbExtServerProperties serverConfig;
    @Mock private EventUtilityService eventUtilityService;

    private CalendarBulkUploadServiceImpl service;

    private final List<String> createdFiles = new ArrayList<>();

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new CalendarBulkUploadServiceImpl(
                storageService, kafkaProducer, cassandraOperation,
                accessTokenValidator, serverConfig, eventUtilityService);
        service.objectMapper = new ObjectMapper();

        when(serverConfig.getCalendarEventBulkUploadContainerName()).thenReturn("calendar-container");
        when(serverConfig.getCalendarEventBulkUploadTopic()).thenReturn("calendar-topic");
        when(serverConfig.getCloudContainerName()).thenReturn("cloud-container");
    }

    @AfterEach
    void tearDown() {
        for (String name : createdFiles) {
            File f = new File(Constants.LOCAL_BASE_PATH + name);
            if (f.exists()) {
                f.delete();
            }
        }
    }

    // ---------- bulkUploadCalendarEvent ----------

    @Test
    void bulkUploadCalendarEvent_blankUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        MockMultipartFile file = new MockMultipartFile("file", "f.xlsx", "application/octet-stream", new byte[]{1});

        SBApiResponse response = service.bulkUploadCalendarEvent(file, "org1", "token", "channel1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadCalendarEvent_alreadyProcessing_returnsTooManyRequests() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> inProgressRecord = new HashMap<>();
        inProgressRecord.put(Constants.STATUS, Constants.STATUS_IN_PROGRESS_UPPERCASE);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Arrays.asList(inProgressRecord));
        MockMultipartFile file = new MockMultipartFile("file", "f.xlsx", "application/octet-stream", new byte[]{1});

        SBApiResponse response = service.bulkUploadCalendarEvent(file, "org1", "token", "channel1");

        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadCalendarEvent_uploadFileFails_returnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        uploadResponse.getParams().setErrmsg("storage failure");
        when(storageService.uploadFile(any(org.springframework.web.multipart.MultipartFile.class), anyString()))
                .thenReturn(uploadResponse);
        MockMultipartFile file = new MockMultipartFile("file", "f.xlsx", "application/octet-stream", new byte[]{1});

        SBApiResponse response = service.bulkUploadCalendarEvent(file, "org1", "token", "channel1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadCalendarEvent_insertRecordFails_returnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        uploadResponse.getResult().put(Constants.NAME, "f.xlsx");
        uploadResponse.getResult().put("url", "http://file-url");
        when(storageService.uploadFile(any(org.springframework.web.multipart.MultipartFile.class), anyString()))
                .thenReturn(uploadResponse);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, "FAILURE");
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        MockMultipartFile file = new MockMultipartFile("file", "f.xlsx", "application/octet-stream", new byte[]{1});

        SBApiResponse response = service.bulkUploadCalendarEvent(file, "org1", "token", "channel1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadCalendarEvent_success_pushesToKafka() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        uploadResponse.getResult().put(Constants.NAME, "f.xlsx");
        uploadResponse.getResult().put("url", "http://file-url");
        when(storageService.uploadFile(any(org.springframework.web.multipart.MultipartFile.class), anyString()))
                .thenReturn(uploadResponse);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        MockMultipartFile file = new MockMultipartFile("file", "f.xlsx", "application/octet-stream", new byte[]{1});

        SBApiResponse response = service.bulkUploadCalendarEvent(file, "org1", "token", "channel1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(kafkaProducer, times(1)).pushWithKey(eq("calendar-topic"), anyMap(), eq("org1"));
    }

    @Test
    void bulkUploadCalendarEvent_exceptionThrown_returnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        when(storageService.uploadFile(any(org.springframework.web.multipart.MultipartFile.class), anyString()))
                .thenThrow(new RuntimeException("boom"));

        MockMultipartFile file = new MockMultipartFile("file", "f.xlsx", "application/octet-stream", new byte[]{1});

        SBApiResponse response = service.bulkUploadCalendarEvent(file, "org1", "token", "channel1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadCalendarEvent_existingRecordsNotInProgress_proceedsWithUpload() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> completedRecord = new HashMap<>();
        completedRecord.put(Constants.STATUS, Constants.SUCCESSFUL_UPPERCASE);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Arrays.asList(completedRecord));
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        uploadResponse.getResult().put(Constants.NAME, "f.xlsx");
        uploadResponse.getResult().put("url", "http://file-url");
        when(storageService.uploadFile(any(org.springframework.web.multipart.MultipartFile.class), anyString()))
                .thenReturn(uploadResponse);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        MockMultipartFile file = new MockMultipartFile("file", "f.xlsx", "application/octet-stream", new byte[]{1});

        SBApiResponse response = service.bulkUploadCalendarEvent(file, "org1", "token", "channel1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    // ---------- updateCalendarBulkUploadStatus ----------

    @Test
    void updateCalendarBulkUploadStatus_success_updatesAllFields() {
        service.updateCalendarBulkUploadStatus("org1", "id1", Constants.STATUS_IN_PROGRESS_UPPERCASE, 5, 3, 2);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_CALENDAR_EVENT_BULK_UPLOAD),
                fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.STATUS_IN_PROGRESS_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(5, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
        assertEquals(3, fieldsCaptor.getValue().get(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(2, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void updateCalendarBulkUploadStatus_negativeCounts_areSkipped() {
        service.updateCalendarBulkUploadStatus("org1", "id1", "", -1, -1, -1);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(false, fieldsCaptor.getValue().containsKey(Constants.STATUS));
        assertEquals(false, fieldsCaptor.getValue().containsKey(Constants.TOTAL_RECORDS));
        assertEquals(false, fieldsCaptor.getValue().containsKey(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(false, fieldsCaptor.getValue().containsKey(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void updateCalendarBulkUploadStatus_exceptionIsSwallowed() {
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("cassandra down"));

        service.updateCalendarBulkUploadStatus("org1", "id1", Constants.FAILED_UPPERCASE, 1, 0, 1);
        // no exception should propagate, but the update should still have been attempted
        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    // ---------- initiateCalendarEventBulkUploadProcess ----------

    @Test
    void initiateCalendarEventBulkUploadProcess_invalidMessage_doesNotDownloadFile() {
        Map<String, String> inputMap = new HashMap<>();
        inputMap.put(Constants.ROOT_ORG_ID, "org1");
        // identifier, fileName, orgName, x-auth-token are missing -> validation fails
        String json = toJson(inputMap);

        service.initiateCalendarEventBulkUploadProcess(json);

        verify(storageService, never()).downloadFile(anyString(), anyString());
    }

    @Test
    void initiateCalendarEventBulkUploadProcess_malformedJson_isHandledGracefully() {
        service.initiateCalendarEventBulkUploadProcess("{not-valid-json");

        verify(storageService, never()).downloadFile(anyString(), anyString());
    }

    @Test
    void initiateCalendarEventBulkUploadProcess_validMessage_triggersDownloadAndProcessing() throws Exception {
        String fileName = "calendar-valid-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeWorkbook(fileName, 0); // header only, no data rows -> quick to process

        Map<String, String> inputMap = new HashMap<>();
        inputMap.put(Constants.ROOT_ORG_ID, "org1");
        inputMap.put(Constants.IDENTIFIER, "id1");
        inputMap.put(Constants.FILE_NAME, fileName);
        inputMap.put(Constants.ORG_NAME, "orgName");
        inputMap.put(Constants.X_AUTH_TOKEN, "token1");
        String json = toJson(inputMap);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        service.initiateCalendarEventBulkUploadProcess(json);

        verify(storageService, times(1)).downloadFile(fileName, "calendar-container");
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    // ---------- processBulkUpload (private, exercised via reflection) ----------

    @Test
    void processBulkUpload_fileNotPresent_marksFailed() throws Exception {
        HashMap<String, String> inputMap = new HashMap<>();
        inputMap.put(Constants.ROOT_ORG_ID, "org1");
        inputMap.put(Constants.IDENTIFIER, "id1");
        inputMap.put(Constants.FILE_NAME, "does-not-exist-" + System.nanoTime() + ".xlsx");

        invokeProcessBulkUpload(inputMap);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBulkUpload_emptySheet_marksFailed() throws Exception {
        String fileName = "calendar-empty-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeWorkbook(fileName, 0);

        HashMap<String, String> inputMap = baseInputMap(fileName);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(0, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_firstRowFullyBlank_breaksAndMarksFailed() throws Exception {
        String fileName = "calendar-blankrow-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            sheet.createRow(0); // header
            Row dataRow = sheet.createRow(1);
            // leave cells 0-3 blank; fill 4-8 with valid values so errList.size() == 4 exactly
            setDateCell(dataRow, 4, daysFromNow(1));
            setDateCell(dataRow, 5, daysFromNow(2));
            dataRow.createCell(6).setCellValue(0.3);
            dataRow.createCell(7).setCellValue(0.5);
            dataRow.createCell(8).setCellValue("Venue A");
            saveWorkbook(workbook, fileName);
        }

        HashMap<String, String> inputMap = baseInputMap(fileName);
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        verify(eventUtilityService, never()).createEvent(anyMap(), anyString());
    }

    @Test
    void processBulkUpload_validRow_createEventSuccess() throws Exception {
        String fileName = "calendar-create-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeValidWorkbook(fileName);

        HashMap<String, String> inputMap = baseInputMap(fileName);

        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.COUNT, Integer.valueOf(0));
        when(eventUtilityService.compositeSearchForEvent(anyMap(), anyString())).thenReturn(searchResult);

        Map<String, Object> createdEvent = new HashMap<>();
        createdEvent.put(Constants.IDENTIFIER, "event1");
        createdEvent.put(Constants.VERSION_KEY, "v1");
        when(eventUtilityService.createEvent(anyMap(), anyString())).thenReturn(createdEvent);

        Map<String, Object> publishedEvent = new HashMap<>();
        publishedEvent.put(Constants.IDENTIFIER, "event1");
        when(eventUtilityService.publishEvent(anyMap(), anyString())).thenReturn(publishedEvent);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        verify(eventUtilityService, times(1)).createEvent(anyMap(), anyString());
        verify(eventUtilityService, times(1)).publishEvent(anyMap(), anyString());

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.SUCCESSFUL_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(0, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processBulkUpload_validRow_updateEventSuccess() throws Exception {
        String fileName = "calendar-update-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeValidWorkbook(fileName);

        HashMap<String, String> inputMap = baseInputMap(fileName);

        Map<String, Object> existingEvent = new HashMap<>();
        existingEvent.put(Constants.IDENTIFIER, "event1");
        existingEvent.put(Constants.VERSION_KEY, "v1");
        List<Map<String, Object>> searchList = new ArrayList<>();
        searchList.add(existingEvent);
        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.COUNT, Integer.valueOf(1));
        searchResult.put(Constants.EVENT_KEY, searchList);
        when(eventUtilityService.compositeSearchForEvent(anyMap(), anyString())).thenReturn(searchResult);

        Map<String, Object> updatedEvent = new HashMap<>();
        updatedEvent.put(Constants.IDENTIFIER, "event1");
        updatedEvent.put(Constants.VERSION_KEY, "v2");
        when(eventUtilityService.updateEvent(anyMap(), anyString())).thenReturn(updatedEvent);

        Map<String, Object> publishedEvent = new HashMap<>();
        publishedEvent.put(Constants.IDENTIFIER, "event1");
        when(eventUtilityService.publishEvent(anyMap(), anyString())).thenReturn(publishedEvent);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        verify(eventUtilityService, times(1)).updateEvent(anyMap(), anyString());
        verify(eventUtilityService, never()).createEvent(anyMap(), anyString());

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.SUCCESSFUL_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBulkUpload_updateEventFails_marksRecordFailed() throws Exception {
        String fileName = "calendar-updatefail-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeValidWorkbook(fileName);

        HashMap<String, String> inputMap = baseInputMap(fileName);

        Map<String, Object> existingEvent = new HashMap<>();
        existingEvent.put(Constants.IDENTIFIER, "event1");
        existingEvent.put(Constants.VERSION_KEY, "v1");
        List<Map<String, Object>> searchList = new ArrayList<>();
        searchList.add(existingEvent);
        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.COUNT, Integer.valueOf(1));
        searchResult.put(Constants.EVENT_KEY, searchList);
        when(eventUtilityService.compositeSearchForEvent(anyMap(), anyString())).thenReturn(searchResult);
        when(eventUtilityService.updateEvent(anyMap(), anyString())).thenReturn(new HashMap<>());

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        verify(eventUtilityService, never()).publishEvent(anyMap(), anyString());

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processBulkUpload_publishEventFails_marksRecordFailed() throws Exception {
        String fileName = "calendar-publishfail-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeValidWorkbook(fileName);

        HashMap<String, String> inputMap = baseInputMap(fileName);

        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.COUNT, Integer.valueOf(0));
        when(eventUtilityService.compositeSearchForEvent(anyMap(), anyString())).thenReturn(searchResult);

        Map<String, Object> createdEvent = new HashMap<>();
        createdEvent.put(Constants.IDENTIFIER, "event1");
        createdEvent.put(Constants.VERSION_KEY, "v1");
        when(eventUtilityService.createEvent(anyMap(), anyString())).thenReturn(createdEvent);
        when(eventUtilityService.publishEvent(anyMap(), anyString())).thenReturn(new HashMap<>());

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processBulkUpload_eventSearchReturnsNull_marksRecordFailed() throws Exception {
        String fileName = "calendar-nosearch-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeValidWorkbook(fileName);

        HashMap<String, String> inputMap = baseInputMap(fileName);
        when(eventUtilityService.compositeSearchForEvent(anyMap(), anyString())).thenReturn(null);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        verify(eventUtilityService, never()).createEvent(anyMap(), anyString());
        verify(eventUtilityService, never()).updateEvent(anyMap(), anyString());

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBulkUpload_uploadThrowsException_marksFailed() throws Exception {
        String fileName = "calendar-uploadex-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeWorkbook(fileName, 0);

        HashMap<String, String> inputMap = baseInputMap(fileName);
        when(storageService.uploadFile(any(File.class), anyString(), anyString()))
                .thenThrow(new RuntimeException("upload failed"));

        invokeProcessBulkUpload(inputMap);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(0, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_uploadReturnsNonOk_marksFailed() throws Exception {
        String fileName = "calendar-uploadnok-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeValidWorkbook(fileName);

        HashMap<String, String> inputMap = baseInputMap(fileName);
        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.COUNT, Integer.valueOf(0));
        when(eventUtilityService.compositeSearchForEvent(anyMap(), anyString())).thenReturn(searchResult);
        Map<String, Object> createdEvent = new HashMap<>();
        createdEvent.put(Constants.IDENTIFIER, "event1");
        when(eventUtilityService.createEvent(anyMap(), anyString())).thenReturn(createdEvent);
        Map<String, Object> publishedEvent = new HashMap<>();
        publishedEvent.put(Constants.IDENTIFIER, "event1");
        when(eventUtilityService.publishEvent(anyMap(), anyString())).thenReturn(publishedEvent);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        uploadResponse.getParams().setErrmsg("disk full");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBulkUpload_invalidColumnTypes_coversTypeMismatchBranches() throws Exception {
        String fileName = "calendar-invalidtypes-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            sheet.createRow(0); // header
            Row row = sheet.createRow(1);
            // Columns expecting STRING values are given NUMERIC values instead.
            row.createCell(0).setCellValue(1.0);
            row.createCell(1).setCellValue(2.0);
            row.createCell(2).setCellValue(3.0);
            row.createCell(3).setCellValue(4.0);
            // Columns expecting NUMERIC (date/time) values are given STRING values instead.
            row.createCell(4).setCellValue("not-a-date");
            row.createCell(5).setCellValue("not-a-date");
            row.createCell(6).setCellValue("not-a-time");
            row.createCell(7).setCellValue("not-a-time");
            row.createCell(8).setCellValue(5.0);
            saveWorkbook(workbook, fileName);
        }

        HashMap<String, String> inputMap = baseInputMap(fileName);
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(1, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_endDateBeforeStartDate_addsValidationMessage() throws Exception {
        String fileName = "calendar-dateorder-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            sheet.createRow(0); // header
            Row row = sheet.createRow(1);
            row.createCell(0).setCellValue("Training A");
            row.createCell(1).setCellValue("http://link");
            row.createCell(2).setCellValue("Description A");
            row.createCell(3).setCellValue("Webinar");
            setDateCell(row, 4, daysFromNow(5));
            setDateCell(row, 5, daysFromNow(1)); // end before start
            row.createCell(6).setCellValue(0.3);
            row.createCell(7).setCellValue(0.6);
            row.createCell(8).setCellValue("Venue A");
            saveWorkbook(workbook, fileName);
        }

        HashMap<String, String> inputMap = baseInputMap(fileName);
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(1, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_blankRowAfterValidRow_breaksWithoutExtraFailure() throws Exception {
        String fileName = "calendar-breaksecond-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            sheet.createRow(0); // header
            Row validRow = sheet.createRow(1);
            validRow.createCell(0).setCellValue("Training A");
            validRow.createCell(1).setCellValue("http://link");
            validRow.createCell(2).setCellValue("Description A");
            validRow.createCell(3).setCellValue("Webinar");
            setDateCell(validRow, 4, daysFromNow(1));
            setDateCell(validRow, 5, daysFromNow(2));
            validRow.createCell(6).setCellValue(0.3);
            validRow.createCell(7).setCellValue(0.6);
            validRow.createCell(8).setCellValue("Venue A");

            Row blankRow = sheet.createRow(2);
            // leave cells 0-3 blank; fill 4-8 with valid values so errList.size() == 4 exactly
            setDateCell(blankRow, 4, daysFromNow(1));
            setDateCell(blankRow, 5, daysFromNow(2));
            blankRow.createCell(6).setCellValue(0.3);
            blankRow.createCell(7).setCellValue(0.5);
            blankRow.createCell(8).setCellValue("Venue B");
            saveWorkbook(workbook, fileName);
        }

        HashMap<String, String> inputMap = baseInputMap(fileName);

        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.COUNT, Integer.valueOf(0));
        when(eventUtilityService.compositeSearchForEvent(anyMap(), anyString())).thenReturn(searchResult);
        Map<String, Object> createdEvent = new HashMap<>();
        createdEvent.put(Constants.IDENTIFIER, "event1");
        when(eventUtilityService.createEvent(anyMap(), anyString())).thenReturn(createdEvent);
        Map<String, Object> publishedEvent = new HashMap<>();
        publishedEvent.put(Constants.IDENTIFIER, "event1");
        when(eventUtilityService.publishEvent(anyMap(), anyString())).thenReturn(publishedEvent);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        // Only the first (valid) row should have been counted; the blank second row breaks the loop.
        assertEquals(1, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(0, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    // ---------- processBulkUpload additional branch coverage ----------

    @Test
    void processBulkUpload_partialMissingDateTimeFields_hitsGenericFailureBranch() throws Exception {
        String fileName = "calendar-partial1-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            sheet.createRow(0); // header
            Row row = sheet.createRow(1);
            row.createCell(0).setCellValue("Training A");
            row.createCell(1).setCellValue("http://link");
            row.createCell(2).setCellValue("Description A");
            row.createCell(3).setCellValue("Webinar");
            // cells 4 (Start date), 5 (End date), 6 (Start time) intentionally left absent -> 3 errors,
            // not the special-cased 4, so this exercises the generic "!errList.isEmpty()" failure branch.
            row.createCell(7).setCellValue(0.6);
            row.createCell(8).setCellValue("Venue A");
            saveWorkbook(workbook, fileName);
        }

        HashMap<String, String> inputMap = baseInputMap(fileName);
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(1, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        verify(eventUtilityService, never()).createEvent(anyMap(), anyString());
    }

    @Test
    void processBulkUpload_missingEndTimeAndVenue_hitsGenericFailureBranch() throws Exception {
        String fileName = "calendar-partial2-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            sheet.createRow(0); // header
            Row row = sheet.createRow(1);
            row.createCell(0).setCellValue("Training A");
            row.createCell(1).setCellValue("http://link");
            row.createCell(2).setCellValue("Description A");
            row.createCell(3).setCellValue("Webinar");
            setDateCell(row, 4, daysFromNow(1));
            setDateCell(row, 5, daysFromNow(2));
            row.createCell(6).setCellValue(0.3);
            // cells 7 (End time) and 8 (Venue) intentionally left absent -> 2 errors
            saveWorkbook(workbook, fileName);
        }

        HashMap<String, String> inputMap = baseInputMap(fileName);
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(1, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBulkUpload_eventFoundButSearchListEmpty_marksUpdateFailure() throws Exception {
        String fileName = "calendar-emptysearchlist-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeValidWorkbook(fileName);

        HashMap<String, String> inputMap = baseInputMap(fileName);

        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.COUNT, Integer.valueOf(1));
        searchResult.put(Constants.EVENT_KEY, new ArrayList<Map<String, Object>>());
        when(eventUtilityService.compositeSearchForEvent(anyMap(), anyString())).thenReturn(searchResult);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        verify(eventUtilityService, never()).updateEvent(anyMap(), anyString());
        verify(eventUtilityService, never()).createEvent(anyMap(), anyString());

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processBulkUpload_updateEventSucceeds_publishEventFails_marksUpdateRecordFailed() throws Exception {
        String fileName = "calendar-updatepublishfail-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeValidWorkbook(fileName);

        HashMap<String, String> inputMap = baseInputMap(fileName);

        Map<String, Object> existingEvent = new HashMap<>();
        existingEvent.put(Constants.IDENTIFIER, "event1");
        existingEvent.put(Constants.VERSION_KEY, "v1");
        List<Map<String, Object>> searchList = new ArrayList<>();
        searchList.add(existingEvent);
        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.COUNT, Integer.valueOf(1));
        searchResult.put(Constants.EVENT_KEY, searchList);
        when(eventUtilityService.compositeSearchForEvent(anyMap(), anyString())).thenReturn(searchResult);

        Map<String, Object> updatedEvent = new HashMap<>();
        updatedEvent.put(Constants.IDENTIFIER, "event1");
        updatedEvent.put(Constants.VERSION_KEY, "v2");
        when(eventUtilityService.updateEvent(anyMap(), anyString())).thenReturn(updatedEvent);
        when(eventUtilityService.publishEvent(anyMap(), anyString())).thenReturn(new HashMap<>());

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        verify(eventUtilityService, times(1)).publishEvent(anyMap(), anyString());
        verify(eventUtilityService, never()).createEvent(anyMap(), anyString());

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processBulkUpload_createEventReturnsEmptyMap_marksCreateFailure() throws Exception {
        String fileName = "calendar-createfail-" + System.nanoTime() + ".xlsx";
        createdFiles.add(fileName);
        writeValidWorkbook(fileName);

        HashMap<String, String> inputMap = baseInputMap(fileName);

        Map<String, Object> searchResult = new HashMap<>();
        searchResult.put(Constants.COUNT, Integer.valueOf(0));
        when(eventUtilityService.compositeSearchForEvent(anyMap(), anyString())).thenReturn(searchResult);
        when(eventUtilityService.createEvent(anyMap(), anyString())).thenReturn(new HashMap<>());

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        invokeProcessBulkUpload(inputMap);

        verify(eventUtilityService, never()).publishEvent(anyMap(), anyString());

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    // ---------- validateReceivedKafkaMessage additional branch coverage ----------

    @Test
    void initiateCalendarEventBulkUploadProcess_missingRootOrgId_doesNotDownloadFile() {
        HashMap<String, String> inputMap = new HashMap<>();
        // ROOT_ORG_ID intentionally omitted -> exercises the "RootOrgId is not present" validation branch
        inputMap.put(Constants.IDENTIFIER, "id1");
        inputMap.put(Constants.FILE_NAME, "somefile.xlsx");
        inputMap.put(Constants.ORG_NAME, "orgName");
        inputMap.put(Constants.X_AUTH_TOKEN, "token1");
        String json = toJson(inputMap);

        service.initiateCalendarEventBulkUploadProcess(json);

        verify(storageService, never()).downloadFile(anyString(), anyString());
    }

    // ---------- helpers ----------

    private HashMap<String, String> baseInputMap(String fileName) {
        HashMap<String, String> inputMap = new HashMap<>();
        inputMap.put(Constants.ROOT_ORG_ID, "org1");
        inputMap.put(Constants.IDENTIFIER, "id1");
        inputMap.put(Constants.FILE_NAME, fileName);
        inputMap.put(Constants.ORG_NAME, "orgName");
        inputMap.put(Constants.X_AUTH_TOKEN, "token1");
        inputMap.put(Constants.CREATED_BY, "user1");
        return inputMap;
    }

    private void invokeProcessBulkUpload(HashMap<String, String> inputMap) throws Exception {
        Method method = CalendarBulkUploadServiceImpl.class.getDeclaredMethod("processBulkUpload", HashMap.class);
        method.setAccessible(true);
        try {
            method.invoke(service, inputMap);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof Exception) {
                throw (Exception) e.getCause();
            }
            throw e;
        }
    }

    private String toJson(Map<String, String> map) {
        try {
            return new ObjectMapper().writeValueAsString(map);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private Date daysFromNow(int days) {
        Calendar cal = Calendar.getInstance();
        cal.add(Calendar.DATE, days);
        return cal.getTime();
    }

    private void setDateCell(Row row, int idx, Date date) {
        row.createCell(idx).setCellValue(date);
    }

    private void writeWorkbook(String fileName, int dataRows) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            sheet.createRow(0); // header row
            for (int i = 0; i < dataRows; i++) {
                sheet.createRow(i + 1);
            }
            saveWorkbook(workbook, fileName);
        }
    }

    private void writeValidWorkbook(String fileName) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            sheet.createRow(0); // header
            Row row = sheet.createRow(1);
            row.createCell(0).setCellValue("Training A");
            row.createCell(1).setCellValue("http://link");
            row.createCell(2).setCellValue("Description A");
            row.createCell(3).setCellValue("Webinar");
            setDateCell(row, 4, daysFromNow(1));
            setDateCell(row, 5, daysFromNow(2));
            row.createCell(6).setCellValue(0.3);
            row.createCell(7).setCellValue(0.6);
            row.createCell(8).setCellValue("Venue A");
            saveWorkbook(workbook, fileName);
        }
    }

    private void saveWorkbook(XSSFWorkbook workbook, String fileName) throws Exception {
        File dir = new File(Constants.LOCAL_BASE_PATH);
        if (!dir.exists()) {
            dir.mkdirs();
        }
        File file = new File(Constants.LOCAL_BASE_PATH + fileName);
        try (FileOutputStream fos = new FileOutputStream(file)) {
            workbook.write(fos);
        }
    }
}
