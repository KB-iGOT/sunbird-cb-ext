package org.sunbird.nongovtuser.service;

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
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.storage.service.StorageService;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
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

class NonGovtUserBulkUploadProcessingServiceImplTest {

    @Mock private CassandraOperation cassandraOperation;
    @Mock private StorageService storageService;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private RedisCacheMgr redisCacheMgr;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private NonGovtUserBulkUploadProcessingServiceImpl service;

    private final List<File> createdFiles = new ArrayList<>();

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new NonGovtUserBulkUploadProcessingServiceImpl(
                objectMapper, cassandraOperation, storageService, serverProperties,
                outboundRequestHandlerService, redisCacheMgr);

        when(serverProperties.getCsvDelimiter()).thenReturn(',');
        when(serverProperties.getNonGovtBulkUploadMaxRows()).thenReturn(1000);
        when(serverProperties.getBulkUploadGenderValue()).thenReturn(Arrays.asList("Male", "Female", "Others"));
        when(serverProperties.getBulkUploadCategoryValue()).thenReturn(Arrays.asList("General", "OBC", "SC", "ST"));
        when(serverProperties.getBulkUploadContainerName()).thenReturn("bulk-upload");
        when(serverProperties.getCloudContainerName()).thenReturn("container");
        when(serverProperties.getSbUrl()).thenReturn("http://localhost");
        when(serverProperties.getLmsBulkNgoUserCreatePath()).thenReturn("/user/create");
        when(serverProperties.getNonGovtUserDefaultRole()).thenReturn("VOLUNTEER");
        when(serverProperties.getNonGovtUserDefaultDesignation()).thenReturn("Volunteer");
        when(serverProperties.getNonGovtUserBulkUploadResultHeaders()).thenReturn(
                "Full Name (mandatory),Mobile Number (mandatory),Email (mandatory),External ID,Gender,Category,"
                        + "Date Of Birth (dd-mm-yyyy),Mother Tongue,Office Pin Code,Tags,Status,Error Details");

        when(redisCacheMgr.keyExists(anyString())).thenReturn(true);
        when(redisCacheMgr.valueExists(anyString(), anyString())).thenReturn(true);

        Map<String, Object> successResponse = new HashMap<>();
        successResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(successResponse);

        SBApiResponse uploadSuccess = new SBApiResponse();
        uploadSuccess.setResponseCode(HttpStatus.OK);
        uploadSuccess.getResult().put(Constants.URL, "http://storage/result.csv");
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

    // ===================== helpers =====================

    private Object invokePrivate(String methodName, Class<?>[] paramTypes, Object... args) throws Exception {
        Method method = NonGovtUserBulkUploadProcessingServiceImpl.class.getDeclaredMethod(methodName, paramTypes);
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
        map.put(Constants.X_AUTH_USER_ORG_ID, "rootOrg1");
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
        return "Full Name (mandatory),Mobile Number (mandatory),Email (mandatory),External ID,Gender,Category,"
                + "Date Of Birth (dd-mm-yyyy),Mother Tongue,Office Pin Code,Tags";
    }

    private String csvRow(String fullName, String mobile, String email, String externalId, String gender,
                          String category, String dob, String motherTongue, String pincode, String tags) {
        String[] fields = {fullName, mobile, email, externalId, gender, category, dob, motherTongue, pincode, tags};
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < fields.length; i++) {
            if (i > 0) {
                sb.append(",");
            }
            String value = fields[i] == null ? "" : fields[i];
            if (value.contains(",")) {
                sb.append("\"").append(value).append("\"");
            } else {
                sb.append(value);
            }
        }
        return sb.toString();
    }

    private byte[] buildWorkbookBytes(String[] headerRow, String[][] dataRows) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            for (int i = 0; i < headerRow.length; i++) {
                header.createCell(i).setCellValue(headerRow[i]);
            }
            for (int r = 0; r < dataRows.length; r++) {
                if (dataRows[r] == null) {
                    continue;
                }
                Row row = sheet.createRow(r + 1);
                String[] values = dataRows[r];
                for (int c = 0; c < values.length; c++) {
                    if (values[c] != null) {
                        row.createCell(c).setCellValue(values[c]);
                    }
                }
            }
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            workbook.write(bos);
            return bos.toByteArray();
        }
    }

    private String[] xlsxBareHeader() {
        return new String[]{"Full Name", "Mobile Number", "Email (mandatory)", "External ID", "Gender", "Category",
                "Date Of Birth (dd-mm-yyyy)", "Mother Tongue", "Office Pin Code", "Tags"};
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> capturedRequestBody() {
        ArgumentCaptor<Map> requestCaptor = ArgumentCaptor.forClass(Map.class);
        verify(outboundRequestHandlerService).fetchResultUsingPost(anyString(), requestCaptor.capture(), anyMap());
        Map<String, Object> request = requestCaptor.getValue();
        return (Map<String, Object>) request.get(Constants.REQUEST);
    }

    // ===================== initiateNonGovtUserBulkUploadProcess: message validation =====================

    @Test
    void initiate_invalidJsonIsHandledGracefully() {
        service.initiateNonGovtUserBulkUploadProcess("not-a-json");
        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void initiate_emptyMessageMapSkipsSilently() {
        service.initiateNonGovtUserBulkUploadProcess("{}");
        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void initiate_missingRequiredFieldsLogsAndSkips() throws Exception {
        HashMap<String, String> map = new HashMap<>();
        map.put(Constants.ROOT_ORG_ID, "rootOrg1");
        String json = objectMapper.writeValueAsString(map);

        service.initiateNonGovtUserBulkUploadProcess(json);

        verifyNoInteractions(cassandraOperation);
        verifyNoInteractions(storageService);
    }

    @Test
    void initiate_downloadFileExceptionIsCaughtByOuterHandler() throws Exception {
        HashMap<String, String> inputDataMap = validInputDataMap("anything.csv");
        String json = objectMapper.writeValueAsString(inputDataMap);
        doThrow(new RuntimeException("storage down")).when(storageService).downloadFile(anyString());

        service.initiateNonGovtUserBulkUploadProcess(json);

        verify(cassandraOperation, times(1)).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void initiate_fileNotPresentMarksFailed() throws Exception {
        HashMap<String, String> inputDataMap = validInputDataMap("missing-" + System.nanoTime() + ".csv");
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_unsupportedExtensionMarksFailed() throws Exception {
        String fileName = "report-" + System.nanoTime() + ".txt";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        createLocalFile(fileName, "some data".getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_emptyCsvFileMarksFailed() throws Exception {
        String fileName = "empty-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        createLocalFile(fileName, (csvHeader() + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getAllValues().get(1);
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
    }

    @Test
    void initiate_tooManyRowsMarksFailed() throws Exception {
        when(serverProperties.getNonGovtBulkUploadMaxRows()).thenReturn(1);
        String fileName = "too-many-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getAllValues().get(1);
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(2, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(2, fields.get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void initiate_corruptXlsxTriggersExceptionHandling() throws Exception {
        String fileName = "corrupt-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        createLocalFile(fileName, "not a real xlsx".getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    // ===================== CSV row processing: success / validation branches =====================

    @Test
    void initiate_fullyPopulatedValidRowProcessesSuccessfullyAndUploadsResult() throws Exception {
        String fileName = "full-valid-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "EXT-1", "Male", "General",
                "01-01-1990", "English", "560001", "tag1,tag2");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        Map<String, Object> statusFields = fieldsCaptor.getAllValues().get(1);
        assertEquals(Constants.SUCCESSFUL_UPPERCASE, statusFields.get(Constants.STATUS));
        assertEquals(1, statusFields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, statusFields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(0, statusFields.get(Constants.FAILED_RECORDS_COUNT));
        Map<String, Object> filePathFields = fieldsCaptor.getAllValues().get(2);
        assertEquals("http://storage/result.csv", filePathFields.get(Constants.FILE_PATH_LOWER));

        Map<String, Object> requestBody = capturedRequestBody();
        assertEquals("John Doe", requestBody.get(Constants.FIRSTNAME));
        assertEquals("9876543210", requestBody.get(Constants.PHONE));
        assertEquals("john@example.com", requestBody.get(Constants.EMAIL));
        assertEquals(Boolean.TRUE, requestBody.get(Constants.EMAIL_VERIFIED));

        @SuppressWarnings("unchecked")
        Map<String, Object> profileDetails = (Map<String, Object>) requestBody.get(Constants.PROFILE_DETAILS);
        @SuppressWarnings("unchecked")
        Map<String, Object> personalDetails = (Map<String, Object>) profileDetails.get(Constants.PERSONAL_DETAILS);
        assertEquals("Male", personalDetails.get(Constants.GENDER));
        assertEquals("General", personalDetails.get(Constants.CATEGORY));
        assertEquals("01-01-1990", personalDetails.get(Constants.DOB));
        assertEquals("English", personalDetails.get(Constants.DOMICILE_MEDIUM));
        assertEquals("john@example.com", personalDetails.get(Constants.PRIMARY_EMAIL));

        @SuppressWarnings("unchecked")
        Map<String, Object> employmentDetails = (Map<String, Object>) profileDetails.get(Constants.EMPLOYMENTDETAILS);
        assertEquals("560001", employmentDetails.get(Constants.PINCODE));

        @SuppressWarnings("unchecked")
        Map<String, Object> additionalProperties = (Map<String, Object>) profileDetails.get(Constants.ADDITIONAL_PROPERTIES);
        assertEquals("EXT-1", additionalProperties.get(Constants.EXTERNAL_SYSTEM_ID));
        assertEquals(Arrays.asList("tag1", "tag2"), additionalProperties.get(Constants.TAG));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> professionalDetails = (List<Map<String, Object>>) profileDetails.get(Constants.PROFESSIONAL_DETAILS);
        assertEquals("Volunteer", professionalDetails.get(0).get(Constants.DESIGNATION));
        assertEquals("OrgOne", professionalDetails.get(0).get(Constants.ORGANISATION_NAME));
    }

    @Test
    void initiate_minimalRowWithOnlyMandatoryFieldsSkipsOptionalBuilderBranches() throws Exception {
        String fileName = "minimal-valid-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("Jane Doe", "9123456780", "jane@example.com", "", "", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        Map<String, Object> requestBody = capturedRequestBody();
        @SuppressWarnings("unchecked")
        Map<String, Object> profileDetails = (Map<String, Object>) requestBody.get(Constants.PROFILE_DETAILS);
        @SuppressWarnings("unchecked")
        Map<String, Object> personalDetails = (Map<String, Object>) profileDetails.get(Constants.PERSONAL_DETAILS);

        assertFalse(personalDetails.containsKey(Constants.GENDER));
        assertFalse(personalDetails.containsKey(Constants.CATEGORY));
        assertFalse(personalDetails.containsKey(Constants.DOB));
        assertFalse(personalDetails.containsKey(Constants.DOMICILE_MEDIUM));
        assertFalse(profileDetails.containsKey(Constants.EMPLOYMENTDETAILS));
        assertFalse(profileDetails.containsKey(Constants.ADDITIONAL_PROPERTIES));
    }

    @Test
    void initiate_missingMandatoryFieldMarksRowFailed() throws Exception {
        String fileName = "missing-mandatory-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        // Only Gender populated so the row is not treated as a completely empty row.
        String row = csvRow("", "", "", "", "Male", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getAllValues().get(1);
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(0, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void initiate_completelyEmptyRowIsSkippedAndCountedAsZero() throws Exception {
        String fileName = "empty-row-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("", "", "", "", "", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getAllValues().get(1);
        assertEquals(Constants.FAILED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(0, fields.get(Constants.TOTAL_RECORDS));
        verifyNoInteractions(outboundRequestHandlerService);
    }

    @Test
    void initiate_invalidEmailAndMobileMarksRowFailed() throws Exception {
        String fileName = "invalid-email-mobile-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "12345", "not-an-email", "", "", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
        verifyNoInteractions(outboundRequestHandlerService);
    }

    @Test
    void initiate_duplicateMobileNumberMarksSecondRowFailedAndOverallPartial() throws Exception {
        String fileName = "duplicate-mobile-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row1 = csvRow("John Doe", "9876543210", "john@example.com", "", "", "", "", "", "", "");
        String row2 = csvRow("Jane Doe", "9876543210", "jane@example.com", "", "", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row1 + "\n" + row2 + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getAllValues().get(1);
        assertEquals(Constants.STATUS_PARTIALLY_COMPLETED_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(2, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(1, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(1, fields.get(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void initiate_invalidGenderAndCategoryMarksRowFailed() throws Exception {
        String fileName = "invalid-gender-category-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "BadGender", "BadCategory",
                "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_invalidMotherTongueMarksRowFailed() throws Exception {
        when(redisCacheMgr.valueExists(anyString(), anyString())).thenReturn(false);
        String fileName = "invalid-mother-tongue-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "", "", "", "Klingon", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_invalidDobMarksRowFailed() throws Exception {
        String fileName = "invalid-dob-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "", "", "31-02-2030", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_invalidOfficePincodeMarksRowFailed() throws Exception {
        String fileName = "invalid-pincode-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "", "", "", "", "12", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_rowProcessingExceptionIsCaughtAndMarksRowFailed() throws Exception {
        when(serverProperties.getBulkUploadGenderValue()).thenThrow(new RuntimeException("config error"));
        String fileName = "row-exception-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "Male", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_createUserEmptyResponseMarksRowFailed() throws Exception {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());
        String fileName = "empty-create-response-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_createUserFailureWithErrorMessageMarksRowFailed() throws Exception {
        Map<String, Object> failureResponse = new HashMap<>();
        failureResponse.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, "DUPLICATE_ENTRY");
        failureResponse.put(Constants.PARAMS, params);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(failureResponse);
        String fileName = "create-failure-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_createUserFailureWithoutErrorMessageUsesGenericError() throws Exception {
        Map<String, Object> failureResponse = new HashMap<>();
        failureResponse.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenReturn(failureResponse);
        String fileName = "create-failure-generic-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_createUserThrowsIllegalArgumentExceptionMarksRowFailed() throws Exception {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenThrow(new IllegalArgumentException("bad request"));
        String fileName = "create-illegal-arg-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_createUserThrowsGenericExceptionMarksRowFailed() throws Exception {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("downstream down"));
        String fileName = "create-generic-exception-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_uploadResultFileFailureSkipsFilePathUpdateButKeepsRowStatus() throws Exception {
        SBApiResponse uploadFailure = new SBApiResponse();
        uploadFailure.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        uploadFailure.getParams().setErrmsg("storage unavailable");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadFailure);

        String fileName = "upload-failure-" + System.nanoTime() + ".csv";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        String row = csvRow("John Doe", "9876543210", "john@example.com", "", "", "", "", "", "", "");
        createLocalFile(fileName, (csvHeader() + "\n" + row + "\n").getBytes(StandardCharsets.UTF_8));
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    // ===================== XLSX processing =====================

    @Test
    void initiate_xlsxValidRowWithBareHeadersProcessesSuccessfully() throws Exception {
        String fileName = "valid-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        byte[] bytes = buildWorkbookBytes(xlsxBareHeader(), new String[][]{
                {"John Doe", "9876543210", "john@example.com", "EXT-1", "Male", "General", "01-01-1990",
                        "English", "560001", "tagA"}
        });
        createLocalFile(fileName, bytes);
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getAllValues().get(1);
        assertEquals(Constants.SUCCESSFUL_UPPERCASE, fields.get(Constants.STATUS));
        assertEquals(1, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
    }

    @Test
    void initiate_xlsxEmptyDataRowsMarksFailed() throws Exception {
        String fileName = "empty-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        byte[] bytes = buildWorkbookBytes(xlsxBareHeader(), new String[][]{});
        createLocalFile(fileName, bytes);
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    @Test
    void initiate_xlsxSkipsNullRowsBetweenDataRows() throws Exception {
        String fileName = "null-row-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        byte[] bytes = buildWorkbookBytes(xlsxBareHeader(), new String[][]{
                null,
                {"John Doe", "9876543210", "john@example.com", "", "", "", "", "", "", ""}
        });
        createLocalFile(fileName, bytes);
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(3)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        Map<String, Object> fields = fieldsCaptor.getAllValues().get(1);
        assertEquals(1, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(Constants.SUCCESSFUL_UPPERCASE, fields.get(Constants.STATUS));
    }

    @Test
    void initiate_xlsxWithNoHeaderRowMarksFailed() throws Exception {
        String fileName = "no-header-" + System.nanoTime() + ".xlsx";
        HashMap<String, String> inputDataMap = validInputDataMap(fileName);
        byte[] bytes;
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            workbook.createSheet("Sheet1");
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            workbook.write(bos);
            bytes = bos.toByteArray();
        }
        createLocalFile(fileName, bytes);
        String json = objectMapper.writeValueAsString(inputDataMap);

        service.initiateNonGovtUserBulkUploadProcess(json);

        ArgumentCaptor<Map> fieldsCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), (Map) fieldsCaptor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, fieldsCaptor.getAllValues().get(1).get(Constants.STATUS));
    }

    // ===================== direct reflection tests for pure helper logic =====================

    @Test
    void getFileExtension_returnsExtensionWithDot() throws Exception {
        assertEquals(".csv", invokePrivate("getFileExtension", new Class<?>[]{String.class}, "users.csv"));
    }

    @Test
    void getFileExtension_returnsEmptyWhenNoDot() throws Exception {
        assertEquals("", invokePrivate("getFileExtension", new Class<?>[]{String.class}, "usersfile"));
    }

    @Test
    void getFileExtension_multipleDotsUsesLastOne() throws Exception {
        assertEquals(".gz", invokePrivate("getFileExtension", new Class<?>[]{String.class}, "archive.tar.gz"));
    }

    @Test
    void normalizeGender_blankReturnsPresentOptionalWithSameValue() throws Exception {
        Object result = invokePrivate("normalizeGender", new Class<?>[]{String.class}, "");
        assertTrue(((java.util.Optional<?>) result).isPresent());
    }

    @Test
    void normalizeGender_validCaseInsensitiveMatchReturnsNormalizedValue() throws Exception {
        Object result = invokePrivate("normalizeGender", new Class<?>[]{String.class}, "male");
        assertEquals("Male", ((java.util.Optional<?>) result).get());
    }

    @Test
    void normalizeGender_invalidValueReturnsEmptyOptional() throws Exception {
        Object result = invokePrivate("normalizeGender", new Class<?>[]{String.class}, "Alien");
        assertFalse(((java.util.Optional<?>) result).isPresent());
    }

    @Test
    void normalizeGender_emptyConfiguredListReturnsEmptyOptional() throws Exception {
        when(serverProperties.getBulkUploadGenderValue()).thenReturn(Collections.emptyList());
        Object result = invokePrivate("normalizeGender", new Class<?>[]{String.class}, "Male");
        assertFalse(((java.util.Optional<?>) result).isPresent());
    }

    @Test
    void normalizeCategory_validMatchReturnsNormalizedValue() throws Exception {
        Object result = invokePrivate("normalizeCategory", new Class<?>[]{String.class}, "obc");
        assertEquals("OBC", ((java.util.Optional<?>) result).get());
    }

    @Test
    void normalizeCategory_emptyConfiguredListReturnsEmptyOptional() throws Exception {
        when(serverProperties.getBulkUploadCategoryValue()).thenReturn(Collections.emptyList());
        Object result = invokePrivate("normalizeCategory", new Class<?>[]{String.class}, "General");
        assertFalse(((java.util.Optional<?>) result).isPresent());
    }

    @Test
    void validateFieldValue_redisHasValue_returnsFalse() throws Exception {
        when(redisCacheMgr.keyExists(Constants.LANGUAGES)).thenReturn(true);
        when(redisCacheMgr.valueExists(Constants.LANGUAGES, "english")).thenReturn(true);

        Object result = invokePrivate("validateFieldValue", new Class<?>[]{String.class}, "English");

        assertEquals(false, result);
    }

    @Test
    void validateFieldValue_redisMissingValue_returnsTrue() throws Exception {
        when(redisCacheMgr.keyExists(Constants.LANGUAGES)).thenReturn(true);
        when(redisCacheMgr.valueExists(Constants.LANGUAGES, "klingon")).thenReturn(false);

        Object result = invokePrivate("validateFieldValue", new Class<?>[]{String.class}, "Klingon");

        assertEquals(true, result);
    }

    @Test
    void validateFieldValue_noRedisKeyFallsBackToCassandraAndFindsValue() throws Exception {
        when(redisCacheMgr.keyExists(Constants.LANGUAGES)).thenReturn(false);
        List<Map<String, Object>> records = new ArrayList<>();
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put("contextname", "English");
        records.add(recordItem);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(records);

        Object result = invokePrivate("validateFieldValue", new Class<?>[]{String.class}, "English");

        assertEquals(false, result);
        verify(redisCacheMgr).putCacheAsStringArray(eq(Constants.LANGUAGES), any(String[].class), isNull());
    }

    @Test
    void validateFieldValue_noRedisKeyAndNoCassandraRecords_returnsTrue() throws Exception {
        when(redisCacheMgr.keyExists(Constants.LANGUAGES)).thenReturn(false);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        Object result = invokePrivate("validateFieldValue", new Class<?>[]{String.class}, "French");

        assertEquals(true, result);
    }

    @Test
    void validateFieldValue_exceptionIsCaughtAndReturnsFalse() throws Exception {
        when(redisCacheMgr.keyExists(anyString())).thenThrow(new RuntimeException("redis down"));

        Object result = invokePrivate("validateFieldValue", new Class<?>[]{String.class}, "English");

        assertEquals(false, result);
    }

    @Test
    void interpretCreateUserResponse_emptyResponseReturnsEmptyResponseError() throws Exception {
        Object result = invokePrivate("interpretCreateUserResponse", new Class<?>[]{Map.class}, new HashMap<>());
        assertEquals(Constants.NON_GOVT_USER_CREATE_EMPTY_RESPONSE_ERROR, result);
    }

    @Test
    void interpretCreateUserResponse_okResponseReturnsNull() throws Exception {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESPONSE_CODE, Constants.OK);
        Object result = invokePrivate("interpretCreateUserResponse", new Class<?>[]{Map.class}, response);
        assertNull(result);
    }

    @Test
    void interpretCreateUserResponse_failureWithErrorMessageReturnsThatMessage() throws Exception {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, "Some failure");
        response.put(Constants.PARAMS, params);
        Object result = invokePrivate("interpretCreateUserResponse", new Class<?>[]{Map.class}, response);
        assertEquals("Some failure", result);
    }

    @Test
    void interpretCreateUserResponse_failureWithoutParamsReturnsGenericError() throws Exception {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        Object result = invokePrivate("interpretCreateUserResponse", new Class<?>[]{Map.class}, response);
        assertEquals(Constants.NON_GOVT_USER_CREATE_ERROR, result);
    }

    @Test
    void isRowCompletelyEmpty_allBlankReturnsTrue() throws Exception {
        Map<String, String> rawRow = new HashMap<>();
        Object result = invokePrivate("isRowCompletelyEmpty",
                new Class<?>[]{String.class, String.class, String.class, String.class, Map.class},
                "", "", "", "", rawRow);
        assertEquals(true, result);
    }

    @Test
    void isRowCompletelyEmpty_mandatoryFieldPresentReturnsFalse() throws Exception {
        Map<String, String> rawRow = new HashMap<>();
        Object result = invokePrivate("isRowCompletelyEmpty",
                new Class<?>[]{String.class, String.class, String.class, String.class, Map.class},
                "John", "", "", "", rawRow);
        assertEquals(false, result);
    }

    @Test
    void isRowCompletelyEmpty_optionalFieldPresentReturnsFalse() throws Exception {
        Map<String, String> rawRow = new HashMap<>();
        rawRow.put(Constants.NON_GOVT_CSV_COLUMN_GENDER, "Male");
        Object result = invokePrivate("isRowCompletelyEmpty",
                new Class<?>[]{String.class, String.class, String.class, String.class, Map.class},
                "", "", "", "", rawRow);
        assertEquals(false, result);
    }

    @Test
    void getResultHeaders_parsesTrimmedCommaSeparatedConfig() throws Exception {
        when(serverProperties.getNonGovtUserBulkUploadResultHeaders()).thenReturn("A, B , C");
        @SuppressWarnings("unchecked")
        List<String> headers = (List<String>) invokePrivate("getResultHeaders", new Class<?>[]{});
        assertEquals(Arrays.asList("A", "B", "C"), headers);
    }
}
