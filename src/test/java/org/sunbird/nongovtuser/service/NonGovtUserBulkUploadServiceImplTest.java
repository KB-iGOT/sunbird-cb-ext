package org.sunbird.nongovtuser.service;

import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.storage.service.StorageService;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class NonGovtUserBulkUploadServiceImplTest {

    @Mock private CassandraOperation cassandraOperation;
    @Mock private StorageService storageService;
    @Mock private Producer kafkaProducer;
    @Mock private CbExtServerProperties serverProperties;

    private NonGovtUserBulkUploadServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new NonGovtUserBulkUploadServiceImpl(cassandraOperation, storageService, kafkaProducer, serverProperties);
        when(serverProperties.getCsvDelimiter()).thenReturn(',');
        when(serverProperties.getBulkUploadContainerName()).thenReturn("container");
        when(serverProperties.getNonGovtUserBulkUploadTopic()).thenReturn("non-govt-topic");
    }

    // ---------- helpers ----------

    private Map<String, Object> targetOrgDetails(String ministryOrStateId, String orgName) {
        Map<String, Object> details = new HashMap<>();
        if (ministryOrStateId != null) {
            details.put(Constants.MINISTRY_STATE_ID, ministryOrStateId);
        }
        details.put(Constants.ORG_NAME_LOWER, orgName);
        return details;
    }

    private void mockNoExistingUploads() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
    }

    private MockMultipartFile buildCsvFile(String content) {
        return new MockMultipartFile("file", "data.csv", "text/csv", content.getBytes(StandardCharsets.UTF_8));
    }

    private byte[] buildXlsxBytes(boolean withHeader, int dataRowCount) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            if (withHeader) {
                Row header = sheet.createRow(0);
                header.createCell(0).setCellValue(Constants.NON_GOVT_CSV_COLUMN_FULL_NAME_HEADER);
                header.createCell(1).setCellValue(Constants.NON_GOVT_CSV_COLUMN_MOBILE_NUMBER_HEADER);
                header.createCell(2).setCellValue(Constants.NON_GOVT_CSV_COLUMN_EMAIL_HEADER);
            }
            for (int i = 1; i <= dataRowCount; i++) {
                Row row = sheet.createRow(i);
                row.createCell(0).setCellValue("name" + i);
                row.createCell(1).setCellValue("90000000" + i);
                row.createCell(2).setCellValue("user" + i + "@test.com");
            }
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            workbook.write(bos);
            return bos.toByteArray();
        }
    }

    private SBApiResponse successUploadResponse() {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        response.getResult().put(Constants.NAME, "data.csv");
        response.getResult().put(Constants.URL, "http://storage/data.csv");
        return response;
    }

    // ---------- bulkUploadNonGovtUsers ----------

    @Test
    void bulkUploadNonGovtUsers_previousUploadInProgressReturnsTooManyRequests() {
        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> record = new HashMap<>();
        record.put(Constants.STATUS, "IN-PROGRESS");
        existing.add(record);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existing);

        SBApiResponse response = service.bulkUploadNonGovtUsers(
                buildCsvFile("Full Name,Mobile Number,Email\n"), "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response.getResponseCode());
        assertEquals(Constants.FAILED_UPPERCASE, response.getParams().getStatus());
    }

    @Test
    void bulkUploadNonGovtUsers_targetOrgNotFoundReturnsBadRequest() {
        mockNoExistingUploads();
        // readTargetOrgDetails shares the same cassandra call signature; return empty on second call too
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.bulkUploadNonGovtUsers(
                buildCsvFile("Full Name,Mobile Number,Email\n"), "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ORGANIZATION_NOT_FOUND, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadNonGovtUsers_orgNotPartOfMinistryReturnsBadRequest() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        List<Map<String, Object>> orgRecords = new ArrayList<>();
        orgRecords.add(targetOrgDetails("someOtherMinistry", "orgName"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>())
                .thenReturn(orgRecords);

        SBApiResponse response = service.bulkUploadNonGovtUsers(
                buildCsvFile("Full Name,Mobile Number,Email\n"), "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.NON_GOVT_BULK_UPLOAD_ORG_NOT_PART_OF_MINISTRY_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadNonGovtUsers_unsupportedFileTypeReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        List<Map<String, Object>> orgRecords = new ArrayList<>();
        orgRecords.add(targetOrgDetails("org1", "orgName"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>())
                .thenReturn(orgRecords);

        MockMultipartFile file = new MockMultipartFile("file", "data.txt", "text/plain", "content".getBytes());

        SBApiResponse response = service.bulkUploadNonGovtUsers(file, "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.NON_GOVT_BULK_UPLOAD_UNSUPPORTED_FILE_TYPE_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadNonGovtUsers_csvMissingMandatoryColumnsReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        List<Map<String, Object>> orgRecords = new ArrayList<>();
        orgRecords.add(targetOrgDetails("org1", "orgName"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>())
                .thenReturn(orgRecords);

        SBApiResponse response = service.bulkUploadNonGovtUsers(
                buildCsvFile("Name,Phone\nfoo,bar\n"), "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.NON_GOVT_BULK_UPLOAD_MANDATORY_COLUMNS_MISSING_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadNonGovtUsers_csvNoDataRowsReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        List<Map<String, Object>> orgRecords = new ArrayList<>();
        orgRecords.add(targetOrgDetails("org1", "orgName"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>())
                .thenReturn(orgRecords);

        SBApiResponse response = service.bulkUploadNonGovtUsers(
                buildCsvFile("Full Name,Mobile Number,Email\n"), "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.NON_GOVT_BULK_UPLOAD_NO_DATA_ROWS_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadNonGovtUsers_xlsxMissingHeaderRowReturnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        List<Map<String, Object>> orgRecords = new ArrayList<>();
        orgRecords.add(targetOrgDetails("org1", "orgName"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>())
                .thenReturn(orgRecords);

        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxBytes(false, 0));

        SBApiResponse response = service.bulkUploadNonGovtUsers(file, "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.NON_GOVT_BULK_UPLOAD_MANDATORY_COLUMNS_MISSING_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadNonGovtUsers_xlsxNoDataRowsReturnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        List<Map<String, Object>> orgRecords = new ArrayList<>();
        orgRecords.add(targetOrgDetails("org1", "orgName"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>())
                .thenReturn(orgRecords);

        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxBytes(true, 0));

        SBApiResponse response = service.bulkUploadNonGovtUsers(file, "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.NON_GOVT_BULK_UPLOAD_NO_DATA_ROWS_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadNonGovtUsers_uploadFailureReturnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        List<Map<String, Object>> orgRecords = new ArrayList<>();
        orgRecords.add(targetOrgDetails("org1", "orgName"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>())
                .thenReturn(orgRecords);

        SBApiResponse failedUpload = new SBApiResponse();
        failedUpload.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failedUpload.getParams().setErrmsg("storage down");
        when(storageService.uploadFile(any(), anyString())).thenReturn(failedUpload);

        MockMultipartFile file = buildCsvFile("Full Name,Mobile Number,Email\nfoo,9000000001,a@b.com\n");

        SBApiResponse response = service.bulkUploadNonGovtUsers(file, "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED_UPPERCASE, response.getParams().getStatus());
    }

    @Test
    void bulkUploadNonGovtUsers_persistFailureReturnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        List<Map<String, Object>> orgRecords = new ArrayList<>();
        orgRecords.add(targetOrgDetails("org1", "orgName"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>())
                .thenReturn(orgRecords);
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUploadResponse());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        MockMultipartFile file = buildCsvFile("Full Name,Mobile Number,Email\nfoo,9000000001,a@b.com\n");

        SBApiResponse response = service.bulkUploadNonGovtUsers(file, "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.NON_GOVT_BULK_UPLOAD_DB_INSERT_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadNonGovtUsers_csvSuccessTriggersKafkaEvent() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        List<Map<String, Object>> orgRecords = new ArrayList<>();
        orgRecords.add(targetOrgDetails("org1", "orgName"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>())
                .thenReturn(orgRecords);
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUploadResponse());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        MockMultipartFile file = buildCsvFile("Full Name,Mobile Number,Email\nfoo,9000000001,a@b.com\n");

        SBApiResponse response = service.bulkUploadNonGovtUsers(file, "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(kafkaProducer).pushWithKey(anyString(), anyMap(), anyString());
    }

    @Test
    void bulkUploadNonGovtUsers_xlsxSuccess() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        List<Map<String, Object>> orgRecords = new ArrayList<>();
        // No ministryOrStateId - blank skips the ministry-ownership check branch.
        orgRecords.add(targetOrgDetails(null, "orgName"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>())
                .thenReturn(orgRecords);
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUploadResponse());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxBytes(true, 1));

        SBApiResponse response = service.bulkUploadNonGovtUsers(file, "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(kafkaProducer).pushWithKey(anyString(), anyMap(), anyString());
    }

    @Test
    void bulkUploadNonGovtUsers_exceptionReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("cassandra down"));

        SBApiResponse response = service.bulkUploadNonGovtUsers(
                buildCsvFile("Full Name,Mobile Number,Email\n"), "org1", "user1", "token", "target1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED_UPPERCASE, response.getParams().getStatus());
        verify(kafkaProducer, never()).pushWithKey(anyString(), any(), anyString());
    }
}
