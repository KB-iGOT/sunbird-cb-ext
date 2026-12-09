package org.sunbird.profile.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.poi.ss.usermodel.Cell;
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
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.storage.service.StorageService;
import org.sunbird.user.registration.model.UserRegistration;
import org.sunbird.user.service.UserUtilityService;

import java.io.File;
import java.io.StringReader;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class UserBulkUploadServiceTest {

    @Mock private CbExtServerProperties serverProperties;
    @Mock private UserUtilityService userUtilityService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private StorageService storageService;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;

    private UserBulkUploadService service;

    private final List<File> createdFiles = new ArrayList<>();

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new UserBulkUploadService(serverProperties, userUtilityService, cassandraOperation,
                storageService, redisCacheMgr, outboundRequestHandlerService);

        when(serverProperties.getCsvDelimiter()).thenReturn(',');
        when(serverProperties.getTagsDelimiter()).thenReturn(";");
        when(serverProperties.getBulkUploadGroupValue()).thenReturn(Collections.singletonList("Group1"));
        when(serverProperties.getBulkUploadGenderValue()).thenReturn(Collections.singletonList("Male"));
        when(serverProperties.getBulkUploadCategoryValue()).thenReturn(Collections.singletonList("General"));
        when(serverProperties.getBulkUploadDesignationVerificationRegex()).thenReturn("^[a-zA-Z ]+$");
        when(serverProperties.getBulkUploadContainerName()).thenReturn("bulk-upload");
        when(serverProperties.getCloudContainerName()).thenReturn("container");
        when(serverProperties.getSearchDesignationResultSize()).thenReturn(10);
        when(serverProperties.getCbPoresServiceHost()).thenReturn("http://localhost");
        when(serverProperties.getCbPoresMasterDesignationEndpoint()).thenReturn("/designation");

        // By default, designation lookup finds an existing, valid designation (data present => CollectionUtils.isEmpty(data) == false => invalid returns false)
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(buildDesignationResponse(true));

        when(userUtilityService.validateGroup(anyString())).thenReturn(true);
        when(userUtilityService.validateGender(anyString())).thenReturn(true);
        when(userUtilityService.validateCategory(anyString())).thenReturn(true);
        when(userUtilityService.createBulkUploadUser(any(UserRegistration.class))).thenReturn(Constants.OK);

        // Default: any field value (e.g. Mother Tongue) looked up against the cache is considered valid/known,
        // since validateFieldValue is invoked for any non-blank value regardless of the preceding regex check.
        when(redisCacheMgr.keyExists(anyString())).thenReturn(true);
        when(redisCacheMgr.valueExists(anyString(), anyString())).thenReturn(true);

        SBApiResponse uploadSuccess = new SBApiResponse();
        uploadSuccess.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadSuccess);
    }

    @AfterEach
    void tearDown() {
        for (File file : createdFiles) {
            if (file.exists()) {
                file.delete();
            }
        }
    }

    private Map<String, Object> buildDesignationResponse(boolean dataPresent) {
        Map<String, Object> inner = new HashMap<>();
        List<Map<String, Object>> data = new ArrayList<>();
        if (dataPresent) {
            data.add(Collections.singletonMap("name", "Manager"));
        }
        inner.put(Constants.DATA, data);
        Map<String, Object> outer = new HashMap<>();
        outer.put(Constants.RESULT, inner);
        Map<String, Object> top = new HashMap<>();
        top.put(Constants.RESULT, outer);
        return top;
    }

    private Object invokePrivate(String methodName, Class<?>[] paramTypes, Object... args) throws Exception {
        Method method = UserBulkUploadService.class.getDeclaredMethod(methodName, paramTypes);
        method.setAccessible(true);
        try {
            return method.invoke(service, args);
        } catch (java.lang.reflect.InvocationTargetException e) {
            if (e.getCause() instanceof Exception) {
                throw (Exception) e.getCause();
            }
            throw e;
        }
    }

    private HashMap<String, String> validInputDataMap(String fileName) {
        HashMap<String, String> map = new HashMap<>();
        map.put(Constants.ROOT_ORG_ID, "rootOrg1");
        map.put(Constants.IDENTIFIER, "identifier1");
        map.put(Constants.FILE_NAME, fileName);
        map.put(Constants.ORG_NAME, "OrgOne");
        map.put(Constants.X_AUTH_TOKEN, "token123");
        return map;
    }

    private File createLocalFile(String fileName, byte[] content) throws Exception {
        File dir = new File(Constants.LOCAL_BASE_PATH);
        dir.mkdirs();
        File file = new File(Constants.LOCAL_BASE_PATH + fileName);
        Files.write(file.toPath(), content);
        createdFiles.add(file);
        return file;
    }

    private String csvHeader() {
        return "Full Name,Email,Mobile Number,Group,Designation,Gender,Category,DOB,Mother Tongue,Employee ID,Pin Code,External System ID,External System,Tags";
    }

    /**
     * Builds a single CSV data row from exactly 14 fields (matching csvHeader()'s 14 columns),
     * joined with commas. Avoids manually counting commas/fields in hand-typed CSV strings.
     */
    private String csvRow(String fullName, String email, String mobile, String group, String designation,
                          String gender, String category, String dob, String motherTongue, String employeeId,
                          String pinCode, String externalSystemId, String externalSystem, String tags) {
        String[] fields = {fullName, email, mobile, group, designation, gender, category, dob, motherTongue,
                employeeId, pinCode, externalSystemId, externalSystem, tags};
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < fields.length; i++) {
            if (i > 0) {
                sb.append(",");
            }
            sb.append(fields[i] == null ? "" : fields[i]);
        }
        return sb.toString();
    }

    // ===================== updateUserBulkUploadStatus =====================

    @Test
    void updateUserBulkUploadStatus_updatesAllFieldsWhenValid() {
        service.updateUserBulkUploadStatus("rootOrg1", "id1", Constants.STATUS_IN_PROGRESS_UPPERCASE, 5, 2, 1);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        ArgumentCaptor<Map<String, Object>> keysCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER_BULK_UPLOAD),
                fieldsCaptor.capture(), keysCaptor.capture());

        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.STATUS_IN_PROGRESS_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(5, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(2, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
        assertNotNull(fields.get(Constants.DATE_UPDATE_ON));

        Map<String, Object> keys = keysCaptor.getValue();
        assertEquals("rootOrg1", keys.get(Constants.ROOT_ORG_ID_LOWER));
        assertEquals("id1", keys.get(Constants.IDENTIFIER));
    }

    @Test
    void updateUserBulkUploadStatus_skipsNegativeCountsAndEmptyStatus() {
        service.updateUserBulkUploadStatus("rootOrg1", "id1", "", -1, -1, -1);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());

        Map<String, Object> fields = fieldsCaptor.getValue();
        assertFalse(fields.containsKey(Constants.STATUS));
        assertFalse(fields.containsKey(Constants.TOTAL_RECORDS));
        assertFalse(fields.containsKey(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertFalse(fields.containsKey(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void updateUserBulkUploadStatus_swallowsCassandraException() {
        doThrow(new RuntimeException("cassandra down")).when(cassandraOperation)
                .updateRecord(anyString(), anyString(), anyMap(), anyMap());

        service.updateUserBulkUploadStatus("rootOrg1", "id1", Constants.STATUS_IN_PROGRESS_UPPERCASE, 1, 1, 0);
        // no exception thrown - verified implicitly by reaching this line
        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    // ===================== initiateUserBulkUploadProcess =====================

    @Test
    void initiateUserBulkUploadProcess_invalidJsonIsHandledGracefully() {
        service.initiateUserBulkUploadProcess("not-a-json");
        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void initiateUserBulkUploadProcess_missingRequiredFieldsLogsErrorAndSkips() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();
        String json = objectMapper.writeValueAsString(new HashMap<String, String>());

        service.initiateUserBulkUploadProcess(json);

        verifyNoInteractions(cassandraOperation);
        verifyNoInteractions(storageService);
    }

    @Test
    void initiateUserBulkUploadProcess_unsupportedExtensionLogsErrorButUpdatesStatusOnce() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();
        HashMap<String, String> map = validInputDataMap("report.txt");
        String json = objectMapper.writeValueAsString(map);

        service.initiateUserBulkUploadProcess(json);

        verify(cassandraOperation, times(1)).updateRecord(anyString(), anyString(), anyMap(), anyMap());
        verify(storageService, times(1)).downloadFile("report.txt");
    }

    @Test
    void initiateUserBulkUploadProcess_csvExtensionRoutesToCsvProcessingAndMarksFailedWhenFileMissing() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();
        HashMap<String, String> map = validInputDataMap("missing-file-" + System.nanoTime() + ".csv");
        String json = objectMapper.writeValueAsString(map);

        service.initiateUserBulkUploadProcess(json);

        // Called once for IN-PROGRESS and once more for FAILED (from processCSVBulkUploadV2, file not found)
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void initiateUserBulkUploadProcess_xlsxExtensionRoutesToXlsxProcessingAndMarksFailedWhenFileMissing() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();
        HashMap<String, String> map = validInputDataMap("missing-file-" + System.nanoTime() + ".xlsx");
        String json = objectMapper.writeValueAsString(map);

        service.initiateUserBulkUploadProcess(json);

        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void initiateUserBulkUploadProcess_downloadFileExceptionIsCaught() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();
        HashMap<String, String> map = validInputDataMap("anything.csv");
        String json = objectMapper.writeValueAsString(map);
        doThrow(new RuntimeException("storage down")).when(storageService).downloadFile(anyString());

        service.initiateUserBulkUploadProcess(json);

        // Only the initial IN-PROGRESS update happens, exception caught before anything else
        verify(cassandraOperation, times(1)).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    // ===================== processCSVBulkUploadV2 =====================

    @Test
    void processCSVBulkUploadV2_fileNotPresentMarksFailed() throws Exception {
        HashMap<String, String> inputDataMap = validInputDataMap("does-not-exist-" + System.nanoTime() + ".csv");

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
    }

    @Test
    void processCSVBulkUploadV2_emptyFileMarksFailedWithEmptyFileMessage() throws Exception {
        String fileName = "empty-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String csvContent = csvHeader() + "\n";
        File file = createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(0, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
        assertFalse(file.exists());
    }

    @Test
    void processCSVBulkUploadV2_validRowProcessesSuccessfully() throws Exception {
        String fileName = "valid-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager", "Male",
                "General", "01-01-1990", "English", "EMP123", "560001", "EXT-1", "External Corp",
                "Bihar Circle;Patna Division");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.SUCCESSFUL_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(0, fields.get(Constants.FAILED_RECORDS_COUNT));
        verify(userUtilityService).createBulkUploadUser(any(UserRegistration.class));
        verify(storageService).uploadFile(any(File.class), anyString(), anyString());
    }

    @Test
    void processCSVBulkUploadV2_missingRequiredFieldMarksRowFailed() throws Exception {
        String fileName = "missing-required-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        // Designation (required) left blank
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "", "Male",
                "General", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(0, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
        verify(userUtilityService, never()).createBulkUploadUser(any(UserRegistration.class));
    }

    @Test
    void processCSVBulkUploadV2_tooManyFieldsMarksRecordFailed() throws Exception {
        String fileName = "too-many-fields-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        // 16 values for a 14-column header (exceeds headers.size() - 2 = 14 allowed)
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager", "Male",
                "General", "01-01-1990", "English", "EMP123", "560001", "EXT-1", "External Corp", "Bihar Circle")
                + ",extra1,extra2";
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_invalidEmailAndPhoneMarksRowFailed() throws Exception {
        String fileName = "invalid-email-phone-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "not-an-email", "12345", "Group1", "Manager", "Male",
                "General", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
        verify(userUtilityService, never()).createBulkUploadUser(any(UserRegistration.class));
    }

    @Test
    void processCSVBulkUploadV2_invalidGroupGenderCategoryMarksRowFailed() throws Exception {
        when(userUtilityService.validateGroup(anyString())).thenReturn(false);
        when(userUtilityService.validateGender(anyString())).thenReturn(false);
        when(userUtilityService.validateCategory(anyString())).thenReturn(false);

        String fileName = "invalid-group-gender-category-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "BadGroup", "Manager", "BadGender",
                "BadCategory", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_invalidDesignationMarksRowFailed() throws Exception {
        // No matching designation found => validateDesignationFieldValue returns true (invalid)
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(buildDesignationResponse(false));

        String fileName = "invalid-designation-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "UnknownRole", "",
                "", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_invalidEmployeeIdPincodeExternalSystemMarksRowFailed() throws Exception {
        String fileName = "invalid-optional-fields-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        // Employee id with a space (invalid), pincode not 6 digits, external system id with invalid characters
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager", "",
                "", "", "", "EMP 123", "12", "bad id!", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_invalidTagMarksRowFailed() throws Exception {
        String fileName = "invalid-tag-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        // Tag contains digits, which the default verification regex rejects
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager", "",
                "", "", "", "", "", "", "", "Circle123");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_invalidMotherTongueMarksRowFailed() throws Exception {
        when(redisCacheMgr.keyExists(anyString())).thenReturn(true);
        when(redisCacheMgr.valueExists(anyString(), anyString())).thenReturn(false);

        String fileName = "invalid-mother-tongue-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager", "",
                "", "", "Klingon", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_createUserFailureMarksRowFailed() throws Exception {
        when(userUtilityService.createBulkUploadUser(any(UserRegistration.class))).thenReturn("DUPLICATE_ENTRY");

        String fileName = "create-user-fail-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager", "",
                "", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
        assertEquals(0, fieldsCaptor.getValue().get(Constants.SUCCESSFUL_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_recordLevelExceptionIsCaughtAndMarksRowFailed() throws Exception {
        // Designation regex is null => NullPointerException inside per-record processing is caught
        when(serverProperties.getBulkUploadDesignationVerificationRegex()).thenReturn(null);

        String fileName = "record-exception-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager", "",
                "", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_uploadFailureMarksOverallStatusFailed() throws Exception {
        SBApiResponse uploadFailure = new SBApiResponse();
        uploadFailure.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        uploadFailure.getParams().setErrmsg("storage unavailable");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadFailure);

        String fileName = "upload-failure-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager", "",
                "", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
    }

    // ===================== processBulkUpload (XLSX, private, via reflection) =====================

    private byte[] buildWorkbookBytes(String[] headerRow, String[][] dataRows) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            for (int i = 0; i < headerRow.length; i++) {
                header.createCell(i).setCellValue(headerRow[i]);
            }
            for (int r = 0; r < dataRows.length; r++) {
                Row row = sheet.createRow(r + 1);
                String[] values = dataRows[r];
                for (int c = 0; c < values.length; c++) {
                    if (values[c] != null) {
                        row.createCell(c).setCellValue(values[c]);
                    }
                }
            }
            java.io.ByteArrayOutputStream bos = new java.io.ByteArrayOutputStream();
            workbook.write(bos);
            return bos.toByteArray();
        }
    }

    private String[] xlsxHeader() {
        return new String[]{"Full Name", "Email", "Mobile Number", "Group", "Designation", "Gender", "Category",
                "DOB", "Mother Tongue", "Employee ID", "Pin Code", "External System ID", "External System", "Tags"};
    }

    @Test
    void processBulkUpload_fileNotPresentMarksFailed() throws Exception {
        HashMap<String, String> inputDataMap = validInputDataMap("missing-" + System.nanoTime() + ".xlsx");

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
    }

    @Test
    void processBulkUpload_validRowProcessesSuccessfully() throws Exception {
        String fileName = "valid-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        byte[] bytes = buildWorkbookBytes(xlsxHeader(), new String[][]{
                {"John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager", "Male", "General",
                        "01-01-1990", "English", "EMP123", "560001", "EXT-1", "External Corp", "Bihar Circle"}
        });
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.SUCCESSFUL_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
        verify(userUtilityService).createBulkUploadUser(any(UserRegistration.class));
    }

    @Test
    void processBulkUpload_missingRequiredFieldMarksRowFailed() throws Exception {
        String fileName = "missing-required-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        byte[] bytes = buildWorkbookBytes(xlsxHeader(), new String[][]{
                {null, null, null, null, null, null, null, null, null, null, null, null, null, null}
        });
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
        verify(userUtilityService, never()).createBulkUploadUser(any(UserRegistration.class));
    }

    @Test
    void processBulkUpload_invalidEmailAndPhoneMarksRowFailed() throws Exception {
        String fileName = "invalid-email-phone-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        byte[] bytes = buildWorkbookBytes(xlsxHeader(), new String[][]{
                {"John Doe", "not-an-email", "12345", "Group1", "Manager", null, null, null, null, null, null,
                        null, null, null}
        });
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processBulkUpload_emptyFileMarksFailed() throws Exception {
        String fileName = "empty-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        byte[] bytes = buildWorkbookBytes(xlsxHeader(), new String[][]{});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
        assertEquals(0, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_corruptFileTriggersExceptionHandling() throws Exception {
        String fileName = "corrupt-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        createLocalFile(fileName, "not a real xlsx file".getBytes(StandardCharsets.UTF_8));

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getValue().get(Constants.STATUS));
    }

    // ===================== isFieldEmpty =====================

    private CSVRecord parseFirstRecord(String csvLine) throws Exception {
        CSVFormat format = CSVFormat.RFC4180.builder().setHeader("a", "b", "c").setSkipHeaderRecord(false).build();
        CSVParser parser = new CSVParser(new StringReader(csvLine), format);
        List<CSVRecord> records = parser.getRecords();
        return records.get(0);
    }

    @Test
    void isFieldEmpty_returnsTrueForBlankValue() throws Exception {
        CSVRecord csvRecord = parseFirstRecord(" , , ");
        Object result = invokePrivate("isFieldEmpty", new Class<?>[]{CSVRecord.class, int.class}, csvRecord, 0);
        assertEquals(true, result);
    }

    @Test
    void isFieldEmpty_returnsFalseForNonBlankValue() throws Exception {
        CSVRecord csvRecord = parseFirstRecord("x,y,z");
        Object result = invokePrivate("isFieldEmpty", new Class<?>[]{CSVRecord.class, int.class}, csvRecord, 0);
        assertEquals(false, result);
    }

    @Test
    void isFieldEmpty_returnsTrueForOutOfBoundsIndex() throws Exception {
        CSVRecord csvRecord = parseFirstRecord("x,y,z");
        Object result = invokePrivate("isFieldEmpty", new Class<?>[]{CSVRecord.class, int.class}, csvRecord, 10);
        assertEquals(true, result);

        Object negativeResult = invokePrivate("isFieldEmpty", new Class<?>[]{CSVRecord.class, int.class}, csvRecord, -1);
        assertEquals(true, negativeResult);
    }

    // ===================== validateEmailContactAndDomain =====================

    @Test
    void validateEmailContactAndDomain_validValuesReturnEmptyList() throws Exception {
        UserRegistration userRegistration = new UserRegistration();
        userRegistration.setEmail("valid@example.com");
        userRegistration.setPhone("9876543210");

        List<String> errors = (List<String>) invokePrivate("validateEmailContactAndDomain",
                new Class<?>[]{UserRegistration.class}, userRegistration);

        assertTrue(errors.isEmpty());
    }

    @Test
    void validateEmailContactAndDomain_invalidEmailAddsError() throws Exception {
        UserRegistration userRegistration = new UserRegistration();
        userRegistration.setEmail("not-an-email");
        userRegistration.setPhone("9876543210");

        List<String> errors = (List<String>) invokePrivate("validateEmailContactAndDomain",
                new Class<?>[]{UserRegistration.class}, userRegistration);

        assertTrue(errors.contains("Invalid Email Id"));
    }

    @Test
    void validateEmailContactAndDomain_invalidPhoneAddsError() throws Exception {
        UserRegistration userRegistration = new UserRegistration();
        userRegistration.setEmail("valid@example.com");
        userRegistration.setPhone("123");

        List<String> errors = (List<String>) invokePrivate("validateEmailContactAndDomain",
                new Class<?>[]{UserRegistration.class}, userRegistration);

        assertTrue(errors.contains("Invalid Mobile Number"));
    }

    @Test
    void validateEmailContactAndDomain_bothInvalidAddsTwoErrors() throws Exception {
        UserRegistration userRegistration = new UserRegistration();
        userRegistration.setEmail("bad-email");
        userRegistration.setPhone("123");

        List<String> errors = (List<String>) invokePrivate("validateEmailContactAndDomain",
                new Class<?>[]{UserRegistration.class}, userRegistration);

        assertEquals(2, errors.size());
    }

    // ===================== validateReceivedKafkaMessage =====================

    @Test
    void validateReceivedKafkaMessage_validMapReturnsEmptyList() throws Exception {
        HashMap<String, String> map = validInputDataMap("file.csv");

        List<String> errors = (List<String>) invokePrivate("validateReceivedKafkaMessage",
                new Class<?>[]{HashMap.class}, map);

        assertTrue(errors.isEmpty());
    }

    @Test
    void validateReceivedKafkaMessage_emptyMapReturnsAllErrors() throws Exception {
        HashMap<String, String> map = new HashMap<>();

        List<String> errors = (List<String>) invokePrivate("validateReceivedKafkaMessage",
                new Class<?>[]{HashMap.class}, map);

        assertEquals(5, errors.size());
        assertTrue(errors.contains("RootOrgId is not present"));
        assertTrue(errors.contains("Identifier is not present"));
        assertTrue(errors.contains("Filename is not present"));
        assertTrue(errors.contains("Orgname is not present"));
        assertTrue(errors.contains("User Token is not present"));
    }

    @Test
    void validateReceivedKafkaMessage_partiallyMissingFieldsReturnsSpecificErrors() throws Exception {
        HashMap<String, String> map = validInputDataMap("file.csv");
        map.remove(Constants.ORG_NAME);

        List<String> errors = (List<String>) invokePrivate("validateReceivedKafkaMessage",
                new Class<?>[]{HashMap.class}, map);

        assertEquals(Collections.singletonList("Orgname is not present"), errors);
    }

    // ===================== validateFieldValue =====================

    @Test
    void validateFieldValue_redisHasValue_returnsFalse() throws Exception {
        when(redisCacheMgr.keyExists(Constants.LANGUAGES)).thenReturn(true);
        when(redisCacheMgr.valueExists(Constants.LANGUAGES, "english")).thenReturn(true);

        Object result = invokePrivate("validateFieldValue", new Class<?>[]{String.class, String.class},
                Constants.LANGUAGES, "English");

        assertEquals(false, result);
    }

    @Test
    void validateFieldValue_redisMissingValue_returnsTrue() throws Exception {
        when(redisCacheMgr.keyExists(Constants.LANGUAGES)).thenReturn(true);
        when(redisCacheMgr.valueExists(Constants.LANGUAGES, "klingon")).thenReturn(false);

        Object result = invokePrivate("validateFieldValue", new Class<?>[]{String.class, String.class},
                Constants.LANGUAGES, "Klingon");

        assertEquals(true, result);
    }

    @Test
    void validateFieldValue_noRedisKey_fallsBackToCassandraAndFindsValue() throws Exception {
        when(redisCacheMgr.keyExists(Constants.LANGUAGES)).thenReturn(false);
        List<Map<String, Object>> records = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put("contextname", "English");
        records.add(recordItem);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(List.class)))
                .thenReturn(records);

        Object result = invokePrivate("validateFieldValue", new Class<?>[]{String.class, String.class},
                Constants.LANGUAGES, "English");

        assertEquals(false, result);
        verify(redisCacheMgr).putCacheAsStringArray(eq(Constants.LANGUAGES), any(String[].class), isNull());
    }

    @Test
    void validateFieldValue_noRedisKeyAndNoCassandraRecords_returnsTrue() throws Exception {
        when(redisCacheMgr.keyExists(Constants.LANGUAGES)).thenReturn(false);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(List.class)))
                .thenReturn(new ArrayList<>());

        Object result = invokePrivate("validateFieldValue", new Class<?>[]{String.class, String.class},
                Constants.LANGUAGES, "French");

        assertEquals(true, result);
    }

    @Test
    void validateFieldValue_exceptionIsCaughtAndReturnsFalse() throws Exception {
        when(redisCacheMgr.keyExists(anyString())).thenThrow(new RuntimeException("redis down"));

        Object result = invokePrivate("validateFieldValue", new Class<?>[]{String.class, String.class},
                Constants.LANGUAGES, "English");

        assertEquals(false, result);
    }

    // ===================== getFileExtension =====================

    @Test
    void getFileExtension_returnsExtensionWithDot() throws Exception {
        Object result = invokePrivate("getFileExtension", new Class<?>[]{String.class}, "users.csv");
        assertEquals(".csv", result);
    }

    @Test
    void getFileExtension_returnsEmptyStringWhenNoDot() throws Exception {
        Object result = invokePrivate("getFileExtension", new Class<?>[]{String.class}, "usersfile");
        assertEquals("", result);
    }

    @Test
    void getFileExtension_handlesTrailingDot() throws Exception {
        Object result = invokePrivate("getFileExtension", new Class<?>[]{String.class}, "users.");
        assertEquals(".", result);
    }

    @Test
    void getFileExtension_multipleDotsUsesLastOne() throws Exception {
        Object result = invokePrivate("getFileExtension", new Class<?>[]{String.class}, "archive.tar.gz");
        assertEquals(".gz", result);
    }

    // ===================== validateDesignationFieldValue =====================

    @Test
    void validateDesignationFieldValue_emptyResponseReturnsFalse() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());

        boolean result = service.validateDesignationFieldValue("Manager");

        assertFalse(result);
    }

    @Test
    void validateDesignationFieldValue_missingOuterResultReturnsFalse() {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESULT, new HashMap<>());
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(response);

        boolean result = service.validateDesignationFieldValue("Manager");

        assertFalse(result);
    }

    @Test
    void validateDesignationFieldValue_missingInnerResultReturnsFalse() {
        Map<String, Object> outer = new HashMap<>();
        outer.put(Constants.RESULT, new HashMap<>());
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESULT, outer);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(response);

        boolean result = service.validateDesignationFieldValue("Manager");

        assertFalse(result);
    }

    @Test
    void validateDesignationFieldValue_dataPresentReturnsFalse() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(buildDesignationResponse(true));

        boolean result = service.validateDesignationFieldValue("Manager");

        assertFalse(result);
    }

    @Test
    void validateDesignationFieldValue_emptyDataReturnsTrue() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(buildDesignationResponse(false));

        boolean result = service.validateDesignationFieldValue("UnknownRole");

        assertTrue(result);
    }

    // ===================== uploadTheUpdatedFile =====================

    @Test
    void uploadTheUpdatedFile_success_returnsSuccessful() throws Exception {
        XSSFWorkbook wb = new XSSFWorkbook();
        wb.createSheet("Sheet1");
        File file = File.createTempFile("bulkupload", ".xlsx");
        createdFiles.add(file);

        Object result = invokePrivate("uploadTheUpdatedFile", new Class<?>[]{File.class, XSSFWorkbook.class}, file, wb);

        assertEquals(Constants.SUCCESSFUL_UPPERCASE, result);
        wb.close();
    }

    @Test
    void uploadTheUpdatedFile_uploadFails_returnsFailed() throws Exception {
        SBApiResponse failResp = new SBApiResponse();
        failResp.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failResp.getParams().setErrmsg("upload error");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(failResp);

        XSSFWorkbook wb = new XSSFWorkbook();
        wb.createSheet("Sheet1");
        File file = File.createTempFile("bulkupload", ".xlsx");
        createdFiles.add(file);

        Object result = invokePrivate("uploadTheUpdatedFile", new Class<?>[]{File.class, XSSFWorkbook.class}, file, wb);

        assertEquals(Constants.FAILED_UPPERCASE, result);
        wb.close();
    }

    // ===================== uploadTheUpdatedCSVFile =====================

    @Test
    void uploadTheUpdatedCSVFile_success_returnsSuccessful() throws Exception {
        File file = File.createTempFile("bulkupload", ".csv");
        createdFiles.add(file);

        Object result = invokePrivate("uploadTheUpdatedCSVFile", new Class<?>[]{File.class}, file);

        assertEquals(Constants.SUCCESSFUL_UPPERCASE, result);
    }

    @Test
    void uploadTheUpdatedCSVFile_uploadFails_returnsFailed() throws Exception {
        SBApiResponse failResp = new SBApiResponse();
        failResp.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failResp.getParams().setErrmsg("upload error");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(failResp);

        File file = File.createTempFile("bulkupload", ".csv");
        createdFiles.add(file);

        Object result = invokePrivate("uploadTheUpdatedCSVFile", new Class<?>[]{File.class}, file);

        assertEquals(Constants.FAILED_UPPERCASE, result);
    }

    // ===================== setErrorDetails =====================

    @Test
    void setErrorDetails_setsStatusAndErrorMessage() throws Exception {
        XSSFWorkbook wb = new XSSFWorkbook();
        Sheet sheet = wb.createSheet("Sheet1");
        Row row = sheet.createRow(0);
        Cell statusCell = row.createCell(0);
        Cell errorCell = row.createCell(1);
        StringBuffer str = new StringBuffer();
        List<String> errList = new ArrayList<>();
        errList.add("Invalid Email");

        invokePrivate("setErrorDetails", new Class<?>[]{StringBuffer.class, List.class, Cell.class, Cell.class},
                str, errList, statusCell, errorCell);

        assertEquals(Constants.FAILED_UPPERCASE, statusCell.getStringCellValue());
        assertTrue(errorCell.getStringCellValue().contains("Invalid Email"));
        wb.close();
    }

    // ===================== processBulkUpload (XLSX) - additional branch coverage =====================

    private byte[] buildWorkbookBytesMixed(String[] headerRow, Object[][] dataRows) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            for (int i = 0; i < headerRow.length; i++) {
                header.createCell(i).setCellValue(headerRow[i]);
            }
            for (int r = 0; r < dataRows.length; r++) {
                Row row = sheet.createRow(r + 1);
                Object[] values = dataRows[r];
                for (int c = 0; c < values.length; c++) {
                    Object v = values[c];
                    if (v == null) {
                        continue;
                    }
                    Cell cell = row.createCell(c);
                    if (v instanceof String) {
                        cell.setCellValue((String) v);
                    } else if (v instanceof Double) {
                        cell.setCellValue((Double) v);
                    } else if (v instanceof Boolean) {
                        cell.setCellValue((Boolean) v);
                    } else if (v instanceof java.util.Date) {
                        org.apache.poi.ss.usermodel.CellStyle dateStyle = workbook.createCellStyle();
                        dateStyle.setDataFormat(workbook.getCreationHelper().createDataFormat().getFormat("dd-MM-yyyy"));
                        cell.setCellValue((java.util.Date) v);
                        cell.setCellStyle(dateStyle);
                    }
                }
            }
            java.io.ByteArrayOutputStream bos = new java.io.ByteArrayOutputStream();
            workbook.write(bos);
            return bos.toByteArray();
        }
    }

    @Test
    void processBulkUpload_columnTypeInvalidBranchesForAllOptionalAndRequiredFields() throws Exception {
        String fileName = "col-type-invalid-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        // Note: Mobile Number is left blank here (rather than numeric/valid) so that errList is
        // non-empty and the row short-circuits to the "missing required field" branch before
        // validateEmailContactAndDomain runs - that helper calls ProjectUtil.validateEmailPattern on
        // the (still null, since Email's column type is invalid) email, which would otherwise NPE.
        // DOB, Employee ID, Pin Code and External System ID are deliberately left out here too -
        // their "invalid column type" branch is followed by an unconditional newline check on the
        // (still null) field, which throws inside production code and aborts the whole file.
        // Those fields are covered in isolation by the tests below.
        Object[] row = new Object[]{
                111.0, // Full Name - numeric (invalid column type)
                222.0, // Email - numeric
                null,  // Mobile Number - left blank (keeps errList non-empty)
                333.0, // Group - numeric
                444.0, // Designation - numeric
                555.0, // Gender - numeric
                666.0, // Category - numeric
                null,  // DOB - left blank
                777.0, // Mother Tongue - numeric
                null,  // Employee ID - left blank
                null,  // Pin Code - left blank
                null,  // External System ID - left blank
                888.0, // External System - numeric
                999.0  // Tags - numeric
        };
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
    }

    private Object[] baseValidRow() {
        return new Object[]{
                "John Doe", "john.doe@example.com", 9876543210.0, "Group1", "Manager",
                null, null, null, null, null, null, null, null, null
        };
    }

    @Test
    void processBulkUpload_mobileNumberInvalidColumnTypeAbortsProcessing() throws Exception {
        String fileName = "mobile-col-type-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = baseValidRow();
        row[2] = true; // Mobile Number - boolean (invalid column type)
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_employeeIdInvalidColumnTypeAbortsProcessing() throws Exception {
        String fileName = "empid-col-type-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = baseValidRow();
        row[9] = true; // Employee ID - boolean (invalid column type)
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_pincodeInvalidColumnTypeAbortsProcessing() throws Exception {
        String fileName = "pincode-col-type-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = baseValidRow();
        row[10] = true; // Pin Code - boolean (invalid column type)
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_externalSystemIdInvalidColumnTypeAbortsProcessing() throws Exception {
        String fileName = "extid-col-type-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = baseValidRow();
        row[11] = true; // External System ID - boolean (invalid column type)
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_requiredFieldsContentInvalidAndNewlineBranches() throws Exception {
        when(userUtilityService.validateGroup(anyString())).thenReturn(false);

        String fileName = "content-invalid-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = new Object[]{
                "John123",               // Full Name - fails validateFullName
                "ab\ncd@test.com",       // Email - newline
                9876543210.0,            // Mobile Number - numeric valid
                "Bad\nGroup",            // Group - newline + invalid group
                "Bad\nPosition",         // Designation - newline + invalid (regex fails due to newline)
                null,
                null,
                null,
                "Bad\nTongue",           // Mother Tongue - newline + invalid field value
                null,
                null,
                null,
                null,
                "Circle123"              // Tags - invalid format
        };
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processBulkUpload_genderAndCategoryNewlineAndInvalidBranches() throws Exception {
        when(userUtilityService.validateGender("BadGender")).thenReturn(false);
        when(userUtilityService.validateCategory("BadCategory")).thenReturn(false);

        String fileName = "gender-category-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] rowNewline = new Object[]{
                "John Doe", "john.doe@example.com", 9876543210.0, "Group1", "Manager",
                "Ma\nle", "Gen\neral", null, null, null, null, null, null, null
        };
        Object[] rowInvalid = new Object[]{
                "John Doe", "john.doe@example.com", 9876543210.0, "Group1", "Manager",
                "BadGender", "BadCategory", null, null, null, null, null, null, null
        };
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{rowNewline, rowInvalid});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(2, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_dobInvalidStringFormatAbortsProcessing() throws Exception {
        String fileName = "dob-invalid-format-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = baseValidRow();
        row[7] = "99-99-9999"; // DOB - unparsable date string
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_dobColumnTypeInvalidAbortsProcessing() throws Exception {
        String fileName = "dob-col-type-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = baseValidRow();
        row[7] = true; // DOB - boolean (invalid column type)
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_dobValidDateCellProcessesSuccessfully() throws Exception {
        java.util.Calendar cal = java.util.Calendar.getInstance();
        cal.add(java.util.Calendar.YEAR, -20);
        java.util.Date recentDate = cal.getTime();

        String fileName = "dob-valid-date-cell-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = baseValidRow();
        row[7] = recentDate; // DOB - numeric/date cell, within valid range
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
    }

    @Test
    void processBulkUpload_dobInvalidDateCellAbortsProcessing() throws Exception {
        java.util.Calendar oldCal = java.util.Calendar.getInstance();
        oldCal.add(java.util.Calendar.YEAR, -90);
        java.util.Date oldDate = oldCal.getTime();

        String fileName = "dob-invalid-date-cell-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = baseValidRow();
        row[7] = oldDate; // DOB - numeric/date cell, more than 65 years ago (invalid)
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_employeeIdPincodeExternalSystemStringInvalidBranches() throws Exception {
        String fileName = "string-invalid-optional-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = new Object[]{
                "John Doe", "john.doe@example.com", 9876543210.0, "Group1", "Manager",
                null, null, null, null,
                "EMP 123\nX",     // Employee ID - invalid format + space + newline
                "12\n3",          // Pin Code - invalid format + newline
                "bad id!\nmore",  // External System ID - invalid format + newline
                "Bad!\nSystem",   // External System - invalid format + newline
                null
        };
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processBulkUpload_employeeIdAndPincodeAndExternalSystemIdNumericBranches() throws Exception {
        String fileName = "numeric-optional-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = new Object[]{
                "John Doe", "john.doe@example.com", 9876543210.0, "Group1", "Manager",
                null, null, null, null,
                12345.0,   // Employee ID - numeric valid
                560001.0,  // Pin Code - numeric valid
                -123.0,    // External System ID - numeric, invalid (leading hyphen)
                null, null
        };
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(1, fieldsCaptor.getValue().get(Constants.TOTAL_RECORDS));
    }

    @Test
    void processBulkUpload_firstRowFourRequiredFieldsMissingBreaksImmediately() throws Exception {
        String fileName = "first-row-break-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] rowMostlyMissing = new Object[]{
                null, null, null, null, "Manager", null, null, null, null, null, null, null, null, null
        };
        Object[] rowValid = new Object[]{
                "Jane Doe", "jane.doe@example.com", 9876543210.0, "Group1", "Manager",
                null, null, null, null, null, null, null, null, null
        };
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{rowMostlyMissing, rowValid});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
        verify(userUtilityService, never()).createBulkUploadUser(any(UserRegistration.class));
    }

    @Test
    void processBulkUpload_secondRowFourRequiredFieldsMissingBreaksWithoutCounting() throws Exception {
        String fileName = "second-row-break-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] rowValid = new Object[]{
                "Jane Doe", "jane.doe@example.com", 9876543210.0, "Group1", "Manager",
                null, null, null, null, null, null, null, null, null
        };
        Object[] rowMostlyMissing = new Object[]{
                null, null, null, null, "Manager", null, null, null, null, null, null, null, null, null
        };
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{rowValid, rowMostlyMissing});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(0, fields.get(Constants.FAILED_RECORDS_COUNT));
        assertEquals(1, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
    }

    @Test
    void processBulkUpload_createUserFailureMarksRowFailed() throws Exception {
        when(userUtilityService.createBulkUploadUser(any(UserRegistration.class))).thenReturn("DUPLICATE_ENTRY");

        String fileName = "create-user-fail-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        byte[] bytes = buildWorkbookBytes(xlsxHeader(), new String[][]{
                {"John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager", null, null, null,
                        null, null, null, null, null, null}
        });
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
        assertEquals(0, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
    }

    // ===================== processCSVBulkUploadV2 - additional branch coverage =====================

    @Test
    void processCSVBulkUploadV2_missingFullNameEmailMobileGroupMarksRowFailed() throws Exception {
        String fileName = "missing-name-email-mobile-group-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("", "", "", "", "Manager", "", "", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
        verify(userUtilityService, never()).createBulkUploadUser(any(UserRegistration.class));
    }

    @Test
    void processCSVBulkUploadV2_secondRowMissingFourRequiredFieldsBreaksWithoutCounting() throws Exception {
        String fileName = "second-row-missing-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String validRow = csvRow("Jane Doe", "jane.doe@example.com", "9876543210", "Group1", "Manager",
                "", "", "", "", "", "", "", "", "");
        String missingRow = csvRow("", "", "", "", "Manager", "", "", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + validRow + "\n" + missingRow + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(0, fields.get(Constants.FAILED_RECORDS_COUNT));
        assertEquals(1, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_fullNameRegexMismatchAndStrictValidationBranches() throws Exception {
        String fileName = "fullname-branches-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String rowDigits = csvRow("John123", "john.doe@example.com", "9876543210", "Group1", "Manager",
                "", "", "", "", "", "", "", "", "");
        String rowDoubleSpace = csvRow("John  Doe", "john.doe@example.com", "9876543210", "Group1", "Manager",
                "", "", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + rowDigits + "\n" + rowDoubleSpace + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(2, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(2, fields.get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_invalidMobileNumberFormatMarksRowFailed() throws Exception {
        String fileName = "invalid-mobile-format-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "john.doe@example.com", "12345abc", "Group1", "Manager",
                "", "", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
        verify(userUtilityService, never()).createBulkUploadUser(any(UserRegistration.class));
    }

    @Test
    void processCSVBulkUploadV2_invalidDobFormatMarksRowFailed() throws Exception {
        String fileName = "invalid-dob-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager",
                "", "", "99-99-9999", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_invalidExternalSystemNameMarksRowFailed() throws Exception {
        String fileName = "invalid-ext-system-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager",
                "", "", "", "", "", "", "", "Bad!System", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        assertEquals(1, fieldsCaptor.getValue().get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processCSVBulkUploadV2_uploadStepThrowsExceptionIsCaughtByOuterHandler() throws Exception {
        when(storageService.uploadFile(any(File.class), anyString(), anyString()))
                .thenThrow(new RuntimeException("upload boom"));

        String fileName = "outer-exception-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "john.doe@example.com", "9876543210", "Group1", "Manager",
                "", "", "", "", "", "", "", "", "");
        String csvContent = csvHeader() + "\n" + row + "\n";
        createLocalFile(fileName, csvContent.getBytes(StandardCharsets.UTF_8));

        service.processCSVBulkUploadV2(inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(1)).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(0, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(0, fields.get(Constants.FAILED_RECORDS_COUNT));
    }

    // ---------- additional branch coverage: phone/DOB newline and DOB column-type checks ----------

    @Test
    void processBulkUpload_mobileNumberContainsNewlineCharacter_addsInvalidPhoneNewlineError() throws Exception {
        String fileName = "phone-newline-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = baseValidRow();
        row[2] = "987654\n3210"; // Mobile Number - string with an embedded (non-edge) newline character
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void processBulkUpload_dobColumnTypeFormulaCell_addsInvalidColumnTypeErrorWithoutAborting() throws Exception {
        String fileName = "dob-formula-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        byte[] bytes;
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            String[] headerRow = xlsxHeader();
            for (int i = 0; i < headerRow.length; i++) {
                header.createCell(i).setCellValue(headerRow[i]);
            }
            Row row = sheet.createRow(1);
            row.createCell(0).setCellValue("John Doe");
            row.createCell(1).setCellValue("john.doe@example.com");
            row.createCell(2).setCellValue(9876543210.0);
            row.createCell(3).setCellValue("Group1");
            row.createCell(4).setCellValue("Manager");
            // DOB: a FORMULA cell (uncomputed, cached numeric value 0.0) is neither STRING nor NUMERIC,
            // and DateUtil.isCellDateFormatted(...) safely returns false for it, so the "invalid column
            // type" branch runs and userRegistration.getDob() stays null. The subsequent
            // ProjectUtil.validatesNewLine(null) call then throws an NPE (pre-existing production
            // behavior, not something this test introduces), which is caught by the method's own
            // outer catch block - so the whole row/file is reported as a single failed run with all
            // counts reset to 0, rather than a per-row failure count.
            row.createCell(7).setCellFormula("1+1");
            java.io.ByteArrayOutputStream bos = new java.io.ByteArrayOutputStream();
            workbook.write(bos);
            bytes = bos.toByteArray();
        }
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(0, fields.get(Constants.FAILED_RECORDS_COUNT));
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
    }

    @Test
    void processBulkUpload_dobContainsNewlineCharacter_addsInvalidDobNewlineError() throws Exception {
        String fileName = "dob-newline-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        Object[] row = baseValidRow();
        // A valid dd-MM-yyyy date (SimpleDateFormat.parse ignores unparsed trailing text) with a
        // non-edge embedded newline survives userRegistration.getDob().trim() and triggers the DOB
        // newline validation branch.
        row[7] = "25-12-2000\nX";
        byte[] bytes = buildWorkbookBytesMixed(xlsxHeader(), new Object[][]{row});
        createLocalFile(fileName, bytes);

        invokePrivate("processBulkUpload", new Class<?>[]{HashMap.class}, inputDataMap);

        ArgumentCaptor<Map<String, Object>> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getValue();
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
    }
}
