package org.sunbird.org.service;

import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.org.util.ExcelUtil;
import org.sunbird.org.util.FrameworkUtil;
import org.sunbird.storage.service.StorageServiceImpl;
import org.sunbird.user.service.UserUtilityService;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrgHierarchyServiceImplTest {

    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandler;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private ExcelUtil excelUtil;
    @Mock private FrameworkUtil frameworkUtil;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private StorageServiceImpl storageService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private Producer kafkaProducer;
    @Mock private UserUtilityService userUtilityService;

    private OrgHierarchyServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.initMocks(this);
        service = new OrgHierarchyServiceImpl();
        setField("outboundRequestHandler", outboundRequestHandler);
        setField("serverProperties", serverProperties);
        setField("redisCacheMgr", redisCacheMgr);
        setField("objectMapper", new com.fasterxml.jackson.databind.ObjectMapper());
        setField("excelUtil", excelUtil);
        setField("frameworkUtil", frameworkUtil);
        setField("accessTokenValidator", accessTokenValidator);
        setField("storageService", storageService);
        setField("cassandraOperation", cassandraOperation);
        setField("kafkaProducer", kafkaProducer);
        setField("userUtilityService", userUtilityService);

        when(serverProperties.getBulkUploadOrgHierarchyReferenceWorkSpaceName()).thenReturn("Reference");
        when(serverProperties.getBulkUploadOrgHierarchyMasterDesignationWorkSpaceName()).thenReturn("Master");
        when(serverProperties.getBulkUploadOrgHierarchyMasterDataHeaders()).thenReturn(new String[]{"Designation"});
        when(serverProperties.getBulkUploadOrgHierarchyReferencesHeaders()).thenReturn(new String[]{"Code", "Name"});
        when(serverProperties.getOrgHierarchyBulkUploadFileName()).thenReturn("org-hierarchy.xlsx");
        when(serverProperties.getOrgHierarchyBulkUploadContainerName()).thenReturn("container");
        when(serverProperties.getMaximumRowAllowedForDesignationCompetencyUpload()).thenReturn(5);
        when(serverProperties.getOrgHierarchyBulkUploadTopic()).thenReturn("org-hierarchy-topic");
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        when(serverProperties.getBulkUploadStatusFields()).thenReturn(new ArrayList<>());
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = OrgHierarchyServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private Map<String, Object> frameworkTermMap() {
        Map<String, Object> map = new HashMap<>();
        map.put(Constants.CODE, "code1");
        return map;
    }

    private byte[] buildXlsxWithRows(int dataRowCount) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Header");
            for (int i = 1; i <= dataRowCount; i++) {
                Row row = sheet.createRow(i);
                row.createCell(0).setCellValue("value" + i);
            }
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            workbook.write(bos);
            return bos.toByteArray();
        }
    }

    // ---------- bulkUploadOrganisationMapping ----------

    @Test
    void bulkUploadOrganisationMapping_success() throws Exception {
        when(frameworkUtil.populateDataFromFrameworkTerm(anyString())).thenReturn(Collections.singletonList(frameworkTermMap()));

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.bulkUploadOrganisationMapping("rootOrg1", "token", "fwk_123");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void bulkUploadOrganisationMapping_exceptionReturnsInternalServerError() throws Exception {
        when(frameworkUtil.populateDataFromFrameworkTerm(anyString())).thenThrow(new RuntimeException("framework lookup failed"));

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.bulkUploadOrganisationMapping("rootOrg1", "token", "fwk_123");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------- exportOrgHierarchyToExcel ----------

    @Test
    void exportOrgHierarchyToExcel_success() throws Exception {
        when(frameworkUtil.populateDataFromFrameworkTerm(anyString())).thenReturn(Collections.singletonList(frameworkTermMap()));

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.exportOrgHierarchyToExcel("token", "fwk_123");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void exportOrgHierarchyToExcel_exceptionReturnsInternalServerError() throws Exception {
        when(frameworkUtil.populateDataFromFrameworkTerm(anyString())).thenThrow(new RuntimeException("framework lookup failed"));

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.exportOrgHierarchyToExcel("token", "fwk_123");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------- bulkUploadOrgHierarchyMapping ----------

    @Test
    void bulkUploadOrgHierarchyMapping_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", new byte[0]);

        SBApiResponse response = service.bulkUploadOrgHierarchyMapping(file, "rootOrg1", "token", "fwk_123");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadOrgHierarchyMapping_exceedsRowLimitReturnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(serverProperties.getMaximumRowAllowedForDesignationCompetencyUpload()).thenReturn(1);
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxWithRows(3));

        SBApiResponse response = service.bulkUploadOrgHierarchyMapping(file, "rootOrg1", "token", "fwk_123");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadOrgHierarchyMapping_uploadFailureReturnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxWithRows(1));

        SBApiResponse failedUpload = new SBApiResponse();
        failedUpload.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failedUpload.getParams().setErrmsg("storage unavailable");
        when(storageService.uploadFile(any(), anyString())).thenReturn(failedUpload);

        SBApiResponse response = service.bulkUploadOrgHierarchyMapping(file, "rootOrg1", "token", "fwk_123");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadOrgHierarchyMapping_insertFailureReturnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxWithRows(1));

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.xlsx");
        successUpload.getResult().put(Constants.URL, "http://storage/data.xlsx");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        SBApiResponse response = service.bulkUploadOrgHierarchyMapping(file, "rootOrg1", "token", "fwk_123");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadOrgHierarchyMapping_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxWithRows(1));

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.xlsx");
        successUpload.getResult().put(Constants.URL, "http://storage/data.xlsx");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        SBApiResponse response = service.bulkUploadOrgHierarchyMapping(file, "rootOrg1", "token", "fwk_123");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(kafkaProducer).pushWithKey(anyString(), any(), anyString());
    }

    @Test
    void bulkUploadOrgHierarchyMapping_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", new byte[0]);

        SBApiResponse response = service.bulkUploadOrgHierarchyMapping(file, "rootOrg1", "token", "fwk_123");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- downloadFile ----------

    @Test
    void downloadFile_blankUserIdReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        ResponseEntity<org.springframework.core.io.Resource> response =
                service.downloadFile("report.xlsx", "rootOrg1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFile_unauthorizedOrgReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "someOtherOrg");
            info.put(Constants.CHANNEL, "someOtherChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        ResponseEntity<org.springframework.core.io.Resource> response =
                service.downloadFile("report.xlsx", "rootOrg1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFile_missingLocalFileReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "rootOrg1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        ResponseEntity<org.springframework.core.io.Resource> response =
                service.downloadFile("nonexistent-report-" + System.nanoTime() + ".xlsx", "rootOrg1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void downloadFile_emptyUserInfoMapReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        // userUtilityService.getUserDetailsFromDB is a no-op mock here, leaving userInfoMap empty.

        ResponseEntity<org.springframework.core.io.Resource> response =
                service.downloadFile("report.xlsx", "rootOrg1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFile_successReadsAndDeletesLocalFile() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "rootOrg1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        String fileName = "download-success-" + System.nanoTime() + ".xlsx";
        java.nio.file.Path localPath = java.nio.file.Paths.get(Constants.LOCAL_BASE_PATH + fileName);
        java.nio.file.Files.createDirectories(localPath.getParent());
        java.nio.file.Files.write(localPath, "sample-content".getBytes());

        try {
            ResponseEntity<org.springframework.core.io.Resource> response =
                    service.downloadFile(fileName, "rootOrg1", "token");

            assertEquals(HttpStatus.OK, response.getStatusCode());
            assertNotNull(response.getBody());
            // Production code deletes the local file in its finally block.
            assertFalse(java.nio.file.Files.exists(localPath));
        } finally {
            java.nio.file.Files.deleteIfExists(localPath);
        }
    }

    // ---------- getBulkUploadDetailsForOrgHierarchyMapping ----------

    @Test
    void getBulkUploadDetails_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.getBulkUploadDetailsForOrgHierarchyMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getBulkUploadDetails_unauthorizedOrgReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "someOtherOrg");
            info.put(Constants.CHANNEL, "someOtherChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse response = service.getBulkUploadDetailsForOrgHierarchyMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getBulkUploadDetails_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "rootOrg1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        List<Map<String, Object>> records = new ArrayList<>();
        records.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList())).thenReturn(records);

        SBApiResponse response = service.getBulkUploadDetailsForOrgHierarchyMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBulkUploadDetails_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.getBulkUploadDetailsForOrgHierarchyMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }
}
