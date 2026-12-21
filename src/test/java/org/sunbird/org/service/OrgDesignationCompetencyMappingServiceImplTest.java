package org.sunbird.org.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.core.io.Resource;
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
import org.sunbird.storage.service.StorageServiceImpl;
import org.sunbird.user.service.UserUtilityService;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrgDesignationCompetencyMappingServiceImplTest {

    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandler;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private StorageServiceImpl storageService;
    @Mock private Producer kafkaProducer;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private UserUtilityService userUtilityService;
    @Mock private RedisCacheMgr redisCacheMgr;

    private OrgDesignationCompetencyMappingServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new OrgDesignationCompetencyMappingServiceImpl(outboundRequestHandler, serverProperties,
                storageService, kafkaProducer, cassandraOperation, new ObjectMapper(), accessTokenValidator,
                userUtilityService, redisCacheMgr);

        when(serverProperties.getBulkUploadCompetencyYourWorkSpaceName()).thenReturn("YourWorkspace");
        when(serverProperties.getBulkUploadCompetencyReferenceWorkSpaceName()).thenReturn("Reference");
        when(serverProperties.getBulkUploadMasterDesignationWorkSpaceName()).thenReturn("Master");
        when(serverProperties.getBulkUploadCompetencyDesignationFileName()).thenReturn("file.xlsx");
        when(serverProperties.getCompetencyDesignationBulkUploadContainerName()).thenReturn("container");
        when(serverProperties.getCompetencyDesignationBulkUploadTopic()).thenReturn("topic");
        when(serverProperties.getMaximumRowAllowedForDesignationCompetencyUpload()).thenReturn(100);
        when(serverProperties.getMasterCompetencyFrameworkName()).thenReturn("masterFwk");
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameWorkPath()).thenReturn("/framework");
        when(serverProperties.getSbApiKey()).thenReturn("apiKey");
        when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        when(serverProperties.getKmFrameworkTermUpdatePath()).thenReturn("/term/update");
        when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/framework/publish");
        when(serverProperties.getBulkUploadThresholdValue()).thenReturn(1000);
        when(serverProperties.getRedisMasterDataReadTimeOut()).thenReturn(60);
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        when(serverProperties.getBulkUploadStatusFields()).thenReturn(new ArrayList<>());
        when(serverProperties.getCloudContainerName()).thenReturn("cloudContainer");

        SBApiResponse uploadOk = new SBApiResponse();
        uploadOk.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadOk);
    }

    // ---------- helpers to build XLSX bytes ----------

    private byte[] buildXlsxSingleColumn(int dataRowCount) throws Exception {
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

    private byte[] buildCompetencyXlsx(List<String[]> rows) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Designation");
            header.createCell(1).setCellValue("Competency Area");
            header.createCell(2).setCellValue("Competency Theme");
            header.createCell(3).setCellValue("Competency SubTheme");
            for (int i = 0; i < rows.size(); i++) {
                Row row = sheet.createRow(i + 1);
                String[] values = rows.get(i);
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

    private File writeLocalFile(String fileName, byte[] bytes) throws Exception {
        Path dir = Paths.get(Constants.LOCAL_BASE_PATH);
        Files.createDirectories(dir);
        Path path = dir.resolve(fileName);
        Files.write(path, bytes);
        return path.toFile();
    }

    // ---------- helpers to build framework term maps ----------

    private Map<String, Object> wrapFrameworkResponse(List<Map<String, Object>> categories) {
        Map<String, Object> framework = new HashMap<>();
        framework.put(Constants.CATEGORIES, categories);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FRAMEWORK, framework);
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESULT, result);
        return response;
    }

    private List<Map<String, Object>> masterCompetencyCategories() {
        Map<String, Object> subThemeAssoc = new HashMap<>();
        subThemeAssoc.put(Constants.NAME, "SubTheme1");
        subThemeAssoc.put(Constants.IDENTIFIER, "subThemeId1");

        Map<String, Object> themeTerm = new HashMap<>();
        themeTerm.put(Constants.IDENTIFIER, "themeId1");
        themeTerm.put(Constants.NAME, "Theme1");
        themeTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(subThemeAssoc));

        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put("code", "theme");
        themeCategory.put(Constants.TERMS, Collections.singletonList(themeTerm));

        Map<String, Object> areaAssoc = new HashMap<>();
        areaAssoc.put(Constants.NAME, "Theme1");
        areaAssoc.put(Constants.IDENTIFIER, "themeId1");

        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "Area1");
        areaTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(areaAssoc));

        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put("code", "competencyarea");
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(areaCategory);
        categories.add(themeCategory);
        return categories;
    }

    private List<Map<String, Object>> orgFrameworkCategories(boolean subThemeAlreadyAssociated) {
        Map<String, Object> d1 = new HashMap<>();
        d1.put(Constants.NAME, "Designation1");
        List<Map<String, Object>> orgAssociations = new ArrayList<>();
        orgAssociations.add(d1);
        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.ASSOCIATIONS, orgAssociations);
        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", "org");
        orgCategory.put(Constants.TERMS, Collections.singletonList(orgTerm));

        Map<String, Object> subThemeExisting = new HashMap<>();
        subThemeExisting.put(Constants.NAME, "SubTheme1");
        List<Map<String, Object>> competencyAssocList = new ArrayList<>();
        if (subThemeAlreadyAssociated) {
            competencyAssocList.add(subThemeExisting);
        }
        Map<String, Object> competencyTermObj = new HashMap<>();
        competencyTermObj.put(Constants.IDENTIFIER, "themeAssocId1");
        competencyTermObj.put(Constants.CODE, "compThemeCode1");
        competencyTermObj.put(Constants.ASSOCIATIONS, competencyAssocList);
        Map<String, Object> competencyCategory = new HashMap<>();
        competencyCategory.put("code", "competency");
        competencyCategory.put(Constants.TERMS, Collections.singletonList(competencyTermObj));

        Map<String, Object> competencyAreaRef = new HashMap<>();
        competencyAreaRef.put(Constants.NAME, "Area1");
        Map<String, Object> additionalProps = new HashMap<>();
        additionalProps.put(Constants.COMPETENCY_AREA, competencyAreaRef);

        Map<String, Object> themeAssoc = new HashMap<>();
        themeAssoc.put(Constants.NAME, "Theme1");
        themeAssoc.put(Constants.IDENTIFIER, "themeAssocId1");
        themeAssoc.put(Constants.ADDITIONAL_PROPERTIES, additionalProps);

        Map<String, Object> designationTerm = new HashMap<>();
        designationTerm.put(Constants.NAME, "Designation1");
        designationTerm.put(Constants.CODE, "desigCode1");
        designationTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(themeAssoc));
        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", "designation");
        designationCategory.put(Constants.TERMS, Collections.singletonList(designationTerm));

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(orgCategory);
        categories.add(designationCategory);
        categories.add(competencyCategory);
        return categories;
    }

    private void stubFrameworkCalls(List<Map<String, Object>> orgCategories) {
        doAnswer(invocation -> {
            String url = invocation.getArgument(0);
            if (url.endsWith("masterFwk")) {
                return wrapFrameworkResponse(masterCompetencyCategories());
            }
            return wrapFrameworkResponse(orgCategories);
        }).when(outboundRequestHandler).fetchUsingGetWithHeaders(anyString(), anyMap());
    }

    private void stubGenericTermSuccess() {
        Map<String, Object> genericTermResult = new HashMap<>();
        genericTermResult.put("node_id", Collections.singletonList("abc_code123"));
        Map<String, Object> genericResponse = new HashMap<>();
        genericResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        genericResponse.put(Constants.RESULT, genericTermResult);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(genericResponse);
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(genericResponse);
    }

    private String kafkaMessageJson(String fileName, String frameworkId, String rootOrgId) throws Exception {
        Map<String, String> map = new HashMap<>();
        map.put(Constants.ROOT_ORG_ID, rootOrgId);
        map.put(Constants.IDENTIFIER, "ident1");
        map.put(Constants.FILE_NAME, fileName);
        map.put(Constants.X_AUTH_TOKEN, "token");
        map.put(Constants.FRAMEWORK_ID, frameworkId);
        return new ObjectMapper().writeValueAsString(map);
    }

    // ================= bulkUploadOrganisationCompetencyMapping =================

    @Test
    void bulkUploadOrganisationCompetencyMapping_success() {
        stubFrameworkCalls(orgFrameworkCategories(false));

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.bulkUploadOrganisationCompetencyMapping("rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void bulkUploadOrganisationCompetencyMapping_cacheHit_success() throws Exception {
        String json = new ObjectMapper().writeValueAsString(masterCompetencyCategories());
        when(redisCacheMgr.getCache(anyString())).thenReturn(json);
        stubFrameworkCalls(orgFrameworkCategories(false));

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.bulkUploadOrganisationCompetencyMapping("rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void bulkUploadOrganisationCompetencyMapping_exceptionReturnsInternalServerError() {
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenThrow(new RuntimeException("km lookup failed"));

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.bulkUploadOrganisationCompetencyMapping("rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void bulkUploadOrganisationCompetencyMapping_emptyOrgFrameworkDataStillSucceeds() {
        // Master framework lookup returns proper data, but the org-specific framework
        // lookup returns an empty map so populateDataFromFrameworkTerm() falls through
        // its MapUtils checks and returns null, exercising getOrgAddedDesignation(null).
        doAnswer(invocation -> {
            String url = invocation.getArgument(0);
            if (url.endsWith("masterFwk")) {
                return wrapFrameworkResponse(masterCompetencyCategories());
            }
            return new HashMap<>();
        }).when(outboundRequestHandler).fetchUsingGetWithHeaders(anyString(), anyMap());

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.bulkUploadOrganisationCompetencyMapping("rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    // ================= setUpDropdowns: clearing existing NamedRanges content =================

    @Test
    void setUpDropdowns_clearsExistingMultiRowNamedRangesSheet() throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet yourWorkspaceSheet = workbook.createSheet("YourWorkspace");
            Sheet referenceSheetCompetency = workbook.createSheet("Reference");
            Sheet orgDesignationMasterSheet = workbook.createSheet("Master");

            Row refHeader = referenceSheetCompetency.createRow(0);
            refHeader.createCell(0).setCellValue("Competency Area");
            refHeader.createCell(1).setCellValue("Competency Theme");
            refHeader.createCell(2).setCellValue("Competency SubTheme");
            Row refRow = referenceSheetCompetency.createRow(1);
            refRow.createCell(0).setCellValue("Area1");
            refRow.createCell(1).setCellValue("Theme1");
            refRow.createCell(2).setCellValue("SubTheme1");

            Row masterHeader = orgDesignationMasterSheet.createRow(0);
            masterHeader.createCell(0).setCellValue("Designation");
            Row masterRow = orgDesignationMasterSheet.createRow(1);
            masterRow.createCell(0).setCellValue("Designation1");

            Row workspaceHeader = yourWorkspaceSheet.createRow(0);
            workspaceHeader.createCell(0).setCellValue("Designation");

            // Pre-create the "NamedRanges" sheet with MORE THAN ONE existing row so that
            // lastRowNum > 0 and the row-clearing loop body actually executes.
            Sheet preExisting = workbook.createSheet("NamedRanges");
            preExisting.createRow(0).createCell(0).setCellValue("stale0");
            preExisting.createRow(1).createCell(0).setCellValue("stale1");
            preExisting.createRow(2).createCell(0).setCellValue("stale2");

            service.setUpDropdowns(workbook, yourWorkspaceSheet, orgDesignationMasterSheet, referenceSheetCompetency);
            assertNotNull(workbook.getSheet("NamedRanges"));
        }
    }

    // ================= downloadFile: cleanup failure branch =================

    @Test
    void downloadFile_cleanupFailureLogsWarningAndReturnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "rootOrg1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        // Create a NON-EMPTY DIRECTORY at the expected local path (instead of a regular
        // file). Files.readAllBytes() will then throw IOException (hitting the catch
        // block), and in the finally block file.delete() will fail because the
        // directory is non-empty, exercising the "Failed to delete file" warn branch.
        String fileName = "cleanup-fail-dir-" + System.nanoTime();
        Path dirPath = Paths.get(Constants.LOCAL_BASE_PATH, fileName);
        Files.createDirectories(dirPath);
        Path nestedFile = dirPath.resolve("nested.txt");
        Files.write(nestedFile, "x".getBytes());

        try {
            ResponseEntity<Resource> response = service.downloadFile(fileName, "rootOrg1", "token");
            assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        } finally {
            Files.deleteIfExists(nestedFile);
            Files.deleteIfExists(dirPath);
        }
    }

    // ================= bulkUploadCompetencyDesignationMapping =================

    @Test
    void bulkUploadCompetencyDesignationMapping_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", new byte[0]);

        SBApiResponse response = service.bulkUploadCompetencyDesignationMapping(file, "rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadCompetencyDesignationMapping_exceedsRowLimitReturnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(serverProperties.getMaximumRowAllowedForDesignationCompetencyUpload()).thenReturn(1);
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxSingleColumn(3));

        SBApiResponse response = service.bulkUploadCompetencyDesignationMapping(file, "rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadCompetencyDesignationMapping_uploadFailureReturnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxSingleColumn(1));

        SBApiResponse failedUpload = new SBApiResponse();
        failedUpload.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failedUpload.getParams().setErrmsg("storage unavailable");
        when(storageService.uploadFile(any(MockMultipartFile.class), anyString())).thenReturn(failedUpload);

        SBApiResponse response = service.bulkUploadCompetencyDesignationMapping(file, "rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadCompetencyDesignationMapping_insertFailureReturnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxSingleColumn(1));

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.xlsx");
        successUpload.getResult().put(Constants.URL, "http://storage/data.xlsx");
        when(storageService.uploadFile(any(MockMultipartFile.class), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        SBApiResponse response = service.bulkUploadCompetencyDesignationMapping(file, "rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadCompetencyDesignationMapping_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxSingleColumn(1));

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.xlsx");
        successUpload.getResult().put(Constants.URL, "http://storage/data.xlsx");
        when(storageService.uploadFile(any(MockMultipartFile.class), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        SBApiResponse response = service.bulkUploadCompetencyDesignationMapping(file, "rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(kafkaProducer).pushWithKey(anyString(), any(), anyString());
    }

    @Test
    void bulkUploadCompetencyDesignationMapping_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", new byte[0]);

        SBApiResponse response = service.bulkUploadCompetencyDesignationMapping(file, "rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= getBulkUploadDetailsForCompetencyDesignationMapping =================

    @Test
    void getBulkUploadDetails_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.getBulkUploadDetailsForCompetencyDesignationMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getBulkUploadDetails_unauthorizedOrgReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "someOtherOrg");
            info.put(Constants.CHANNEL, "someOtherChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse response = service.getBulkUploadDetailsForCompetencyDesignationMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getBulkUploadDetails_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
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

        SBApiResponse response = service.getBulkUploadDetailsForCompetencyDesignationMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBulkUploadDetails_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.getBulkUploadDetailsForCompetencyDesignationMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= downloadFile =================

    @Test
    void downloadFile_blankUserIdReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        ResponseEntity<Resource> response = service.downloadFile("report.xlsx", "rootOrg1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFile_unauthorizedOrgReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "someOtherOrg");
            info.put(Constants.CHANNEL, "someOtherChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        ResponseEntity<Resource> response = service.downloadFile("report.xlsx", "rootOrg1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFile_missingLocalFileReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "rootOrg1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        ResponseEntity<Resource> response =
                service.downloadFile("nonexistent-report-" + System.nanoTime() + ".xlsx", "rootOrg1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void downloadFile_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "rootOrg1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        String fileName = "download-success-" + System.nanoTime() + ".xlsx";
        writeLocalFile(fileName, "dummy content".getBytes());

        ResponseEntity<Resource> response = service.downloadFile(fileName, "rootOrg1", "token");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertFalse(Paths.get(Constants.LOCAL_BASE_PATH, fileName).toFile().exists());
    }

    // ================= updateOrgCompetencyDesignationMappingBulkUploadStatus =================

    @Test
    void updateOrgCompetencyDesignationMappingBulkUploadStatus_normalUpdate() {
        service.updateOrgCompetencyDesignationMappingBulkUploadStatus("rootOrg1", "ident1", Constants.STATUS_IN_PROGRESS_UPPERCASE, 5, 2, 1);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void updateOrgCompetencyDesignationMappingBulkUploadStatus_emptyStatusAndNegativeCounts() {
        service.updateOrgCompetencyDesignationMappingBulkUploadStatus("rootOrg1", "ident1", "", -1, -1, -1);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void updateOrgCompetencyDesignationMappingBulkUploadStatus_exceptionIsSwallowed() {
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("cassandra down"));

        service.updateOrgCompetencyDesignationMappingBulkUploadStatus("rootOrg1", "ident1", Constants.FAILED_UPPERCASE, 1, 0, 1);
        // no exception should propagate, but the update should still have been attempted
        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    // ================= setUpDropdowns =================

    @Test
    void setUpDropdowns_populatesNamedRangesAndValidations() throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet yourWorkspaceSheet = workbook.createSheet("YourWorkspace");
            Sheet referenceSheetCompetency = workbook.createSheet("Reference");
            Sheet orgDesignationMasterSheet = workbook.createSheet("Master");

            Row refHeader = referenceSheetCompetency.createRow(0);
            refHeader.createCell(0).setCellValue("Competency Area");
            refHeader.createCell(1).setCellValue("Competency Theme");
            refHeader.createCell(2).setCellValue("Competency SubTheme");
            Row refRow = referenceSheetCompetency.createRow(1);
            refRow.createCell(0).setCellValue("Area1");
            refRow.createCell(1).setCellValue("Theme1");
            refRow.createCell(2).setCellValue("SubTheme1");

            Row masterHeader = orgDesignationMasterSheet.createRow(0);
            masterHeader.createCell(0).setCellValue("Designation");
            Row masterRow = orgDesignationMasterSheet.createRow(1);
            masterRow.createCell(0).setCellValue("Designation1");

            Row workspaceHeader = yourWorkspaceSheet.createRow(0);
            workspaceHeader.createCell(0).setCellValue("Designation");

            // Pre-create the "NamedRanges" sheet with existing content so the
            // "clear existing content" branch of createOrUpdateNamedRangesSheet is exercised.
            Sheet preExisting = workbook.createSheet("NamedRanges");
            preExisting.createRow(0).createCell(0).setCellValue("stale");

            service.setUpDropdowns(workbook, yourWorkspaceSheet, orgDesignationMasterSheet, referenceSheetCompetency);
            assertNotNull(workbook.getSheet("NamedRanges"));
            assertTrue(workbook.isSheetHidden(workbook.getSheetIndex("NamedRanges")));
        }
    }

    // ================= initiateCompetencyDesignationBulkUploadProcess / processBulkUpload =================

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_invalidKafkaMessage() {
        service.initiateCompetencyDesignationBulkUploadProcess("{}");
        verify(cassandraOperation, org.mockito.Mockito.never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_malformedJson() {
        service.initiateCompetencyDesignationBulkUploadProcess("not-a-valid-json");
        verify(cassandraOperation, org.mockito.Mockito.never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_fileNotDownloadedResultsInFailure() throws Exception {
        stubFrameworkCalls(orgFrameworkCategories(false));
        String fileName = "missing-file-" + System.nanoTime() + ".xlsx";
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_emptyFileResultsInFailure() throws Exception {
        stubFrameworkCalls(orgFrameworkCategories(false));
        String fileName = "empty-file-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(new String[]{}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_corruptFileTriggersCatchBlock() throws Exception {
        stubFrameworkCalls(orgFrameworkCategories(false));
        String fileName = "corrupt-file-" + System.nanoTime() + ".xlsx";
        writeLocalFile(fileName, "this is not a real xlsx file".getBytes());
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_invalidDesignationForOrg() throws Exception {
        stubFrameworkCalls(orgFrameworkCategories(false));
        String fileName = "invalid-designation-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"UnknownDesignation", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_missingDesignationCell() throws Exception {
        stubFrameworkCalls(orgFrameworkCategories(false));
        String fileName = "missing-cell-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{null, "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_alreadyAssociatedResultsInFailure() throws Exception {
        stubFrameworkCalls(orgFrameworkCategories(true));
        String fileName = "already-associated-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_fullSuccess() throws Exception {
        stubFrameworkCalls(orgFrameworkCategories(false));
        stubGenericTermSuccess();
        String fileName = "full-success-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawSuccessful = captor.getAllValues().stream()
                .anyMatch(m -> Constants.SUCCESSFUL.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawSuccessful);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_uploadOfUpdatedFileFails() throws Exception {
        stubFrameworkCalls(orgFrameworkCategories(false));
        stubGenericTermSuccess();
        SBApiResponse failedUpload = new SBApiResponse();
        failedUpload.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failedUpload.getParams().setErrmsg("cloud unavailable");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(failedUpload);

        String fileName = "upload-fails-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    // ================= additional coverage: reflection helper =================

    private Object invokePrivate(String methodName, Class<?>[] paramTypes, Object... args) throws Exception {
        java.lang.reflect.Method method = OrgDesignationCompetencyMappingServiceImpl.class.getDeclaredMethod(methodName, paramTypes);
        method.setAccessible(true);
        return method.invoke(service, args);
    }

    private List<Map<String, Object>> masterCompetencyCategoriesWithEmptyAreaAssociations() {
        Map<String, Object> themeTerm = new HashMap<>();
        themeTerm.put(Constants.IDENTIFIER, "themeId1");
        themeTerm.put(Constants.NAME, "Theme1");
        themeTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(new HashMap<>()));

        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put("code", "theme");
        themeCategory.put(Constants.TERMS, Collections.singletonList(themeTerm));

        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "Area1");
        areaTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());

        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put("code", "competencyarea");
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(areaCategory);
        categories.add(themeCategory);
        return categories;
    }

    // ================= getCodeValue =================

    @Test
    void getCodeValue_extractsTrailingSegmentAfterUnderscore() throws Exception {
        String result = (String) invokePrivate("getCodeValue", new Class<?>[]{String.class}, "do_12345_code123");
        assertEquals("code123", result);
    }

    @Test
    void getCodeValue_noUnderscore_returnsWholeValue() throws Exception {
        String result = (String) invokePrivate("getCodeValue", new Class<?>[]{String.class}, "plainvalue");
        assertEquals("plainvalue", result);
    }

    @Test
    void getCodeValue_endsWithUnderscore_returnsNull() throws Exception {
        String result = (String) invokePrivate("getCodeValue", new Class<?>[]{String.class}, "do_12345_");
        assertNull(result);
    }

    // ================= validateCompetencyHierarchy =================

    @Test
    @SuppressWarnings("unchecked")
    void validateCompetencyHierarchy_areaMismatch_returnsFalseWithMessage() throws Exception {
        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.COMPETENCY_AREA_NAME, "WrongArea");
        infoMap.put(Constants.COMPETENCY_THEME_NAME, "Theme1");
        infoMap.put(Constants.COMPETENCY_SUB_THEME_NAME, "SubTheme1");

        Map<String, Object> result = (Map<String, Object>) invokePrivate(
                "validateCompetencyHierarchy", new Class<?>[]{Map.class, List.class},
                infoMap, masterCompetencyCategories());

        assertFalse((boolean) result.get(Constants.STATUS));
        assertTrue(((String) result.get(Constants.ERROR_MESSAGE)).contains("competency Area is not proper"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void validateCompetencyHierarchy_themeMismatch_returnsFalseWithMessage() throws Exception {
        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.COMPETENCY_AREA_NAME, "Area1");
        infoMap.put(Constants.COMPETENCY_THEME_NAME, "WrongTheme");
        infoMap.put(Constants.COMPETENCY_SUB_THEME_NAME, "SubTheme1");

        Map<String, Object> result = (Map<String, Object>) invokePrivate(
                "validateCompetencyHierarchy", new Class<?>[]{Map.class, List.class},
                infoMap, masterCompetencyCategories());

        assertFalse((boolean) result.get(Constants.STATUS));
        assertTrue(((String) result.get(Constants.ERROR_MESSAGE)).contains("theme is not proper"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void validateCompetencyHierarchy_emptyAreaAssociations_returnsFalseWithMessage() throws Exception {
        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.COMPETENCY_AREA_NAME, "Area1");
        infoMap.put(Constants.COMPETENCY_THEME_NAME, "Theme1");
        infoMap.put(Constants.COMPETENCY_SUB_THEME_NAME, "SubTheme1");

        Map<String, Object> result = (Map<String, Object>) invokePrivate(
                "validateCompetencyHierarchy", new Class<?>[]{Map.class, List.class},
                infoMap, masterCompetencyCategoriesWithEmptyAreaAssociations());

        assertFalse((boolean) result.get(Constants.STATUS));
        assertTrue(((String) result.get(Constants.ERROR_MESSAGE)).contains("theme associations not proper"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void validateCompetencyHierarchy_subThemeMismatch_returnsFalseWithMessage() throws Exception {
        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.COMPETENCY_AREA_NAME, "Area1");
        infoMap.put(Constants.COMPETENCY_THEME_NAME, "Theme1");
        infoMap.put(Constants.COMPETENCY_SUB_THEME_NAME, "WrongSubTheme");

        Map<String, Object> result = (Map<String, Object>) invokePrivate(
                "validateCompetencyHierarchy", new Class<?>[]{Map.class, List.class},
                infoMap, masterCompetencyCategories());

        assertFalse((boolean) result.get(Constants.STATUS));
        assertTrue(((String) result.get(Constants.ERROR_MESSAGE)).contains("subTheme is not proper"));
    }

    // ================= addUpdateDesignationCompetencyMapping =================

    private void stubGenericTermSuccessWithMutableNodeIds() {
        doAnswer(invocation -> {
            Map<String, Object> result = new HashMap<>();
            result.put("node_id", new ArrayList<>(Collections.singletonList("abc_code123")));
            Map<String, Object> response = new HashMap<>();
            response.put(Constants.RESPONSE_CODE, Constants.OK);
            response.put(Constants.RESULT, result);
            return response;
        }).when(outboundRequestHandler).fetchResultUsingPost(anyString(), any(), any());
        doAnswer(invocation -> {
            Map<String, Object> result = new HashMap<>();
            result.put("node_id", new ArrayList<>(Collections.singletonList("abc_code123")));
            Map<String, Object> response = new HashMap<>();
            response.put(Constants.RESPONSE_CODE, Constants.OK);
            response.put(Constants.RESULT, result);
            return response;
        }).when(outboundRequestHandler).fetchResultUsingPatch(anyString(), any(), any());
    }

    @Test
    void addUpdateDesignationCompetencyMapping_createNewThemeAndSubTheme_success() throws Exception {
        stubGenericTermSuccessWithMutableNodeIds();

        Map<String, Object> searchCompetencyTheme = new HashMap<>();
        searchCompetencyTheme.put(Constants.IDENTIFIER, "themeId1");
        searchCompetencyTheme.put(Constants.CODE, "themeCode1");
        searchCompetencyTheme.put(Constants.INDEX, 1);
        searchCompetencyTheme.put(Constants.CATEGORY, Constants.COMPETENCY);
        searchCompetencyTheme.put(Constants.NAME, "Theme1");

        Map<String, Object> competencyArea = new HashMap<>();
        competencyArea.put(Constants.NAME, "Area1");
        competencyArea.put(Constants.ASSOCIATIONS, Collections.singletonList(new HashMap<>()));

        Map<String, Object> searchCompetencySubTheme = new HashMap<>();
        searchCompetencySubTheme.put(Constants.IDENTIFIER, "subThemeId1");
        searchCompetencySubTheme.put(Constants.CODE, "subThemeCode1");
        searchCompetencySubTheme.put(Constants.INDEX, 1);
        searchCompetencySubTheme.put(Constants.CATEGORY, Constants.SUBTHEME);
        searchCompetencySubTheme.put(Constants.NAME, "SubTheme1");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.SEARCH_COMPETENCY_THEMES, searchCompetencyTheme);
        infoMap.put(Constants.COMPETENCY_AREA, competencyArea);
        infoMap.put(Constants.SEARCH_COMPETENCY_SUB_THEMES, searchCompetencySubTheme);

        Map<String, Object> existingAssoc = new HashMap<>();
        existingAssoc.put(Constants.IDENTIFIER, "existingAssoc1");
        Map<String, Object> designationObject = new HashMap<>();
        designationObject.put(Constants.CODE, "designationCode1");
        designationObject.put(Constants.ASSOCIATIONS, Collections.singletonList(existingAssoc));

        List<String> invalidErrList = new ArrayList<>();

        invokePrivate("addUpdateDesignationCompetencyMapping",
                new Class<?>[]{String.class, Map.class, Map.class, List.class, boolean.class, Map.class, String.class},
                "fwk123", infoMap, designationObject, invalidErrList, true, null, "org1");

        assertTrue(invalidErrList.isEmpty());
    }

    @Test
    void addUpdateDesignationCompetencyMapping_existingThemeWithPreviousSubThemeAssociations_success() throws Exception {
        stubGenericTermSuccessWithMutableNodeIds();

        Map<String, Object> searchCompetencySubTheme = new HashMap<>();
        searchCompetencySubTheme.put(Constants.IDENTIFIER, "subThemeId1");
        searchCompetencySubTheme.put(Constants.CODE, "subThemeCode1");
        searchCompetencySubTheme.put(Constants.NAME, "SubTheme1");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.SEARCH_COMPETENCY_SUB_THEMES, searchCompetencySubTheme);

        Map<String, Object> existingSubThemeAssoc = new HashMap<>();
        existingSubThemeAssoc.put(Constants.IDENTIFIER, "existingSubThemeAssoc1");
        Map<String, Object> competencyTheme = new HashMap<>();
        competencyTheme.put(Constants.CODE, "themeCode1");
        competencyTheme.put(Constants.ASSOCIATIONS, Collections.singletonList(existingSubThemeAssoc));

        Map<String, Object> designationObject = new HashMap<>();
        designationObject.put(Constants.CODE, "designationCode1");
        designationObject.put(Constants.ASSOCIATIONS, new ArrayList<>());

        List<String> invalidErrList = new ArrayList<>();

        invokePrivate("addUpdateDesignationCompetencyMapping",
                new Class<?>[]{String.class, Map.class, Map.class, List.class, boolean.class, Map.class, String.class},
                "fwk123", infoMap, designationObject, invalidErrList, false, competencyTheme, "org1");

        assertTrue(invalidErrList.isEmpty());
    }

    @Test
    void addUpdateDesignationCompetencyMapping_publishFails_addsError() throws Exception {
        Map<String, Object> genericResult = new HashMap<>();
        genericResult.put("node_id", Collections.singletonList("abc_code123"));
        Map<String, Object> successResponse = new HashMap<>();
        successResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        successResponse.put(Constants.RESULT, genericResult);

        Map<String, Object> publishFailResponse = new HashMap<>();
        publishFailResponse.put(Constants.RESPONSE_CODE, "FAILED");

        doAnswer(invocation -> {
            String url = invocation.getArgument(0);
            if (url.contains("/framework/publish")) {
                return publishFailResponse;
            }
            return successResponse;
        }).when(outboundRequestHandler).fetchResultUsingPost(anyString(), any(), any());
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(successResponse);

        Map<String, Object> searchCompetencySubTheme = new HashMap<>();
        searchCompetencySubTheme.put(Constants.IDENTIFIER, "subThemeId1");
        searchCompetencySubTheme.put(Constants.NAME, "SubTheme1");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.SEARCH_COMPETENCY_SUB_THEMES, searchCompetencySubTheme);

        Map<String, Object> competencyTheme = new HashMap<>();
        competencyTheme.put(Constants.CODE, "themeCode1");

        Map<String, Object> designationObject = new HashMap<>();
        designationObject.put(Constants.CODE, "designationCode1");
        designationObject.put(Constants.ASSOCIATIONS, new ArrayList<>());

        List<String> invalidErrList = new ArrayList<>();

        invokePrivate("addUpdateDesignationCompetencyMapping",
                new Class<?>[]{String.class, Map.class, Map.class, List.class, boolean.class, Map.class, String.class},
                "fwk123", infoMap, designationObject, invalidErrList, false, competencyTheme, "org1");

        assertTrue(invalidErrList.contains("Issue while publish the framework."));
    }

    @Test
    void addUpdateDesignationCompetencyMapping_subThemeAssociationUpdateFails_addsError() throws Exception {
        Map<String, Object> genericResult = new HashMap<>();
        genericResult.put("node_id", Collections.singletonList("abc_code123"));
        Map<String, Object> createSuccessResponse = new HashMap<>();
        createSuccessResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        createSuccessResponse.put(Constants.RESULT, genericResult);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(createSuccessResponse);

        Map<String, Object> patchFailResponse = new HashMap<>();
        patchFailResponse.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(patchFailResponse);

        Map<String, Object> searchCompetencySubTheme = new HashMap<>();
        searchCompetencySubTheme.put(Constants.IDENTIFIER, "subThemeId1");
        searchCompetencySubTheme.put(Constants.NAME, "SubTheme1");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.SEARCH_COMPETENCY_SUB_THEMES, searchCompetencySubTheme);

        Map<String, Object> competencyTheme = new HashMap<>();
        competencyTheme.put(Constants.CODE, "themeCode1");

        Map<String, Object> designationObject = new HashMap<>();
        designationObject.put(Constants.CODE, "designationCode1");
        designationObject.put(Constants.ASSOCIATIONS, new ArrayList<>());

        List<String> invalidErrList = new ArrayList<>();

        invokePrivate("addUpdateDesignationCompetencyMapping",
                new Class<?>[]{String.class, Map.class, Map.class, List.class, boolean.class, Map.class, String.class},
                "fwk123", infoMap, designationObject, invalidErrList, false, competencyTheme, "org1");

        assertTrue(invalidErrList.contains("Issue while adding the associations to the framework for theme."));
    }

    @Test
    void addUpdateDesignationCompetencyMapping_emptySubThemeNodeIds_addsError() throws Exception {
        Map<String, Object> emptyNodeIdResult = new HashMap<>();
        emptyNodeIdResult.put("node_id", new ArrayList<String>());
        Map<String, Object> createResponse = new HashMap<>();
        createResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        createResponse.put(Constants.RESULT, emptyNodeIdResult);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(createResponse);

        Map<String, Object> searchCompetencySubTheme = new HashMap<>();
        searchCompetencySubTheme.put(Constants.IDENTIFIER, "subThemeId1");
        searchCompetencySubTheme.put(Constants.NAME, "SubTheme1");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.SEARCH_COMPETENCY_SUB_THEMES, searchCompetencySubTheme);

        Map<String, Object> designationObject = new HashMap<>();
        designationObject.put(Constants.CODE, "designationCode1");
        designationObject.put(Constants.ASSOCIATIONS, new ArrayList<>());

        List<String> invalidErrList = new ArrayList<>();

        invokePrivate("addUpdateDesignationCompetencyMapping",
                new Class<?>[]{String.class, Map.class, Map.class, List.class, boolean.class, Map.class, String.class},
                "fwk123", infoMap, designationObject, invalidErrList, false, null, "org1");

        assertTrue(invalidErrList.contains("Issue while adding the subTheme to the framework for competency theme."));
    }

    @Test
    void addUpdateDesignationCompetencyMapping_subThemeCreationFails_addsError() throws Exception {
        Map<String, Object> failResponse = new HashMap<>();
        failResponse.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(failResponse);

        Map<String, Object> searchCompetencySubTheme = new HashMap<>();
        searchCompetencySubTheme.put(Constants.IDENTIFIER, "subThemeId1");
        searchCompetencySubTheme.put(Constants.NAME, "SubTheme1");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.SEARCH_COMPETENCY_SUB_THEMES, searchCompetencySubTheme);

        Map<String, Object> designationObject = new HashMap<>();
        designationObject.put(Constants.CODE, "designationCode1");
        designationObject.put(Constants.ASSOCIATIONS, new ArrayList<>());

        List<String> invalidErrList = new ArrayList<>();

        invokePrivate("addUpdateDesignationCompetencyMapping",
                new Class<?>[]{String.class, Map.class, Map.class, List.class, boolean.class, Map.class, String.class},
                "fwk123", infoMap, designationObject, invalidErrList, false, null, "org1");

        assertTrue(invalidErrList.contains("Issue while adding the subTheme to the framework for competency theme."));
    }

    @Test
    void addUpdateDesignationCompetencyMapping_missingCompetencyAreaThrowsAndIsCaught() throws Exception {
        Map<String, Object> searchCompetencyTheme = new HashMap<>();
        searchCompetencyTheme.put(Constants.IDENTIFIER, "themeId1");
        searchCompetencyTheme.put(Constants.NAME, "Theme1");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.SEARCH_COMPETENCY_THEMES, searchCompetencyTheme);
        // Intentionally NOT setting Constants.COMPETENCY_AREA to trigger an NPE inside
        // competencyThemeTermObject(), exercising the catch block.

        Map<String, Object> designationObject = new HashMap<>();
        designationObject.put(Constants.CODE, "designationCode1");
        designationObject.put(Constants.ASSOCIATIONS, new ArrayList<>());

        List<String> invalidErrList = new ArrayList<>();

        invokePrivate("addUpdateDesignationCompetencyMapping",
                new Class<?>[]{String.class, Map.class, Map.class, List.class, boolean.class, Map.class, String.class},
                "fwk123", infoMap, designationObject, invalidErrList, true, null, "org1");

        assertTrue(invalidErrList.contains("Issue while adding the subTheme to the framework for competency theme."));
    }

    // ================= validateUserOrgId (via downloadFile) =================

    @Test
    void downloadFile_userInfoMapEmptyReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        // userUtilityService.getUserDetailsFromDB is intentionally left unstubbed so the
        // userInfoMap stays empty, exercising validateUserOrgId's "return false" branch.

        ResponseEntity<Resource> response = service.downloadFile("report.xlsx", "rootOrg1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    // ================= processBulkUpload: cell validation branches =================

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_allColumnsInvalidTypeResultsInFailure() throws Exception {
        stubFrameworkCalls(orgFrameworkCategories(false));
        String fileName = "invalid-type-" + System.nanoTime() + ".xlsx";
        byte[] bytes;
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Designation");
            header.createCell(1).setCellValue("Competency Area");
            header.createCell(2).setCellValue("Competency Theme");
            header.createCell(3).setCellValue("Competency SubTheme");
            Row row = sheet.createRow(1);
            row.createCell(0).setCellValue(1.0);
            row.createCell(1).setCellValue(2.0);
            row.createCell(2).setCellValue(3.0);
            row.createCell(3).setCellValue(4.0);
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            workbook.write(bos);
            bytes = bos.toByteArray();
        }
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_missingAreaThemeSubThemeCells() throws Exception {
        stubFrameworkCalls(orgFrameworkCategories(false));
        String fileName = "missing-area-theme-subtheme-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", null, null, null}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_progressThresholdTriggersInterimUpdate() throws Exception {
        when(serverProperties.getBulkUploadThresholdValue()).thenReturn(1);
        stubFrameworkCalls(orgFrameworkCategories(false));
        stubGenericTermSuccess();
        String fileName = "threshold-trigger-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    // ================= populateDataFromFrameworkTerm: nested MapUtils branches =================

    @Test
    void bulkUploadOrganisationCompetencyMapping_orgResultEmptyMap_succeeds() {
        doAnswer(invocation -> {
            String url = invocation.getArgument(0);
            if (url.endsWith("masterFwk")) {
                return wrapFrameworkResponse(masterCompetencyCategories());
            }
            Map<String, Object> response = new HashMap<>();
            response.put(Constants.RESULT, new HashMap<>());
            return response;
        }).when(outboundRequestHandler).fetchUsingGetWithHeaders(anyString(), anyMap());

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.bulkUploadOrganisationCompetencyMapping("rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void bulkUploadOrganisationCompetencyMapping_orgFrameworkKeyMissing_succeeds() {
        doAnswer(invocation -> {
            String url = invocation.getArgument(0);
            if (url.endsWith("masterFwk")) {
                return wrapFrameworkResponse(masterCompetencyCategories());
            }
            Map<String, Object> result = new HashMap<>();
            result.put("someOtherKey", "value");
            Map<String, Object> response = new HashMap<>();
            response.put(Constants.RESULT, result);
            return response;
        }).when(outboundRequestHandler).fetchUsingGetWithHeaders(anyString(), anyMap());

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.bulkUploadOrganisationCompetencyMapping("rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    // ================= getOrgAddedDesignation: nested MapUtils/CollectionUtils branches =================

    @Test
    void bulkUploadOrganisationCompetencyMapping_orgCategoryMissing_succeedsWithEmptyDesignations() {
        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", "designation");
        designationCategory.put(Constants.TERMS, new ArrayList<>());
        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(designationCategory);
        stubFrameworkCalls(categories);

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.bulkUploadOrganisationCompetencyMapping("rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void bulkUploadOrganisationCompetencyMapping_orgTermsEmpty_succeedsWithEmptyDesignations() {
        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", "org");
        orgCategory.put(Constants.TERMS, new ArrayList<>());
        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(orgCategory);
        stubFrameworkCalls(categories);

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.bulkUploadOrganisationCompetencyMapping("rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void bulkUploadOrganisationCompetencyMapping_orgAssociationsEmpty_succeedsWithEmptyDesignations() {
        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());
        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", "org");
        orgCategory.put(Constants.TERMS, Collections.singletonList(orgTerm));
        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(orgCategory);
        stubFrameworkCalls(categories);

        ResponseEntity<org.springframework.core.io.ByteArrayResource> response =
                service.bulkUploadOrganisationCompetencyMapping("rootOrg1", "token", "fwk123");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    // ================= populateReferenceSheetCompetency (via reflection) =================

    @Test
    void populateReferenceSheetCompetency_emptyMasterCategories_addsNoRows() throws Exception {
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(wrapFrameworkResponse(new ArrayList<>()));
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Reference");
            invokePrivate("populateReferenceSheetCompetency", new Class<?>[]{Sheet.class}, sheet);
            assertEquals(0, sheet.getPhysicalNumberOfRows());
        }
    }

    @Test
    void populateReferenceSheetCompetency_areaCategoryMissing_addsNoRows() throws Exception {
        Map<String, Object> themeTerm = new HashMap<>();
        themeTerm.put(Constants.IDENTIFIER, "themeId1");
        themeTerm.put(Constants.NAME, "Theme1");
        themeTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());
        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put("code", "theme");
        themeCategory.put(Constants.TERMS, Collections.singletonList(themeTerm));
        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(themeCategory);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(wrapFrameworkResponse(categories));

        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Reference");
            invokePrivate("populateReferenceSheetCompetency", new Class<?>[]{Sheet.class}, sheet);
            assertEquals(0, sheet.getPhysicalNumberOfRows());
        }
    }

    @Test
    void populateReferenceSheetCompetency_themeCategoryMissing_addsNoRows() throws Exception {
        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "Area1");
        areaTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());
        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put("code", "competencyarea");
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));
        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(areaCategory);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(wrapFrameworkResponse(categories));

        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Reference");
            invokePrivate("populateReferenceSheetCompetency", new Class<?>[]{Sheet.class}, sheet);
            assertEquals(0, sheet.getPhysicalNumberOfRows());
        }
    }

    @Test
    void populateReferenceSheetCompetency_areaTermsEmpty_addsNoRows() throws Exception {
        Map<String, Object> themeTerm = new HashMap<>();
        themeTerm.put(Constants.IDENTIFIER, "themeId1");
        themeTerm.put(Constants.NAME, "Theme1");
        themeTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());
        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put("code", "theme");
        themeCategory.put(Constants.TERMS, Collections.singletonList(themeTerm));

        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put("code", "competencyarea");
        areaCategory.put(Constants.TERMS, new ArrayList<>());

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(areaCategory);
        categories.add(themeCategory);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(wrapFrameworkResponse(categories));

        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Reference");
            invokePrivate("populateReferenceSheetCompetency", new Class<?>[]{Sheet.class}, sheet);
            assertEquals(0, sheet.getPhysicalNumberOfRows());
        }
    }

    @Test
    void populateReferenceSheetCompetency_themeTermsEmpty_addsNoRows() throws Exception {
        Map<String, Object> areaAssoc = new HashMap<>();
        areaAssoc.put(Constants.NAME, "Theme1");
        areaAssoc.put(Constants.IDENTIFIER, "themeId1");
        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "Area1");
        areaTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(areaAssoc));
        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put("code", "competencyarea");
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));

        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put("code", "theme");
        themeCategory.put(Constants.TERMS, new ArrayList<>());

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(areaCategory);
        categories.add(themeCategory);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(wrapFrameworkResponse(categories));

        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Reference");
            invokePrivate("populateReferenceSheetCompetency", new Class<?>[]{Sheet.class}, sheet);
            assertEquals(0, sheet.getPhysicalNumberOfRows());
        }
    }

    @Test
    void populateReferenceSheetCompetency_themeObjectIdentifierMismatch_addsNoRows() throws Exception {
        Map<String, Object> areaAssoc = new HashMap<>();
        areaAssoc.put(Constants.NAME, "Theme1");
        areaAssoc.put(Constants.IDENTIFIER, "noMatchId");
        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "Area1");
        areaTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(areaAssoc));
        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put("code", "competencyarea");
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));

        Map<String, Object> themeTerm = new HashMap<>();
        themeTerm.put(Constants.IDENTIFIER, "themeId1");
        themeTerm.put(Constants.NAME, "Theme1");
        themeTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(new HashMap<>()));
        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put("code", "theme");
        themeCategory.put(Constants.TERMS, Collections.singletonList(themeTerm));

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(areaCategory);
        categories.add(themeCategory);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(wrapFrameworkResponse(categories));

        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Reference");
            invokePrivate("populateReferenceSheetCompetency", new Class<?>[]{Sheet.class}, sheet);
            assertEquals(0, sheet.getPhysicalNumberOfRows());
        }
    }

    @Test
    void populateReferenceSheetCompetency_themeObjectAssociationsEmpty_addsNoRows() throws Exception {
        Map<String, Object> areaAssoc = new HashMap<>();
        areaAssoc.put(Constants.NAME, "Theme1");
        areaAssoc.put(Constants.IDENTIFIER, "themeId1");
        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "Area1");
        areaTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(areaAssoc));
        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put("code", "competencyarea");
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));

        Map<String, Object> themeTerm = new HashMap<>();
        themeTerm.put(Constants.IDENTIFIER, "themeId1");
        themeTerm.put(Constants.NAME, "Theme1");
        themeTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());
        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put("code", "theme");
        themeCategory.put(Constants.TERMS, Collections.singletonList(themeTerm));

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(areaCategory);
        categories.add(themeCategory);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(wrapFrameworkResponse(categories));

        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Reference");
            invokePrivate("populateReferenceSheetCompetency", new Class<?>[]{Sheet.class}, sheet);
            assertEquals(0, sheet.getPhysicalNumberOfRows());
        }
    }

    @Test
    void populateReferenceSheetCompetency_duplicateSetEntries_exerciseAllOrBranches() throws Exception {
        Map<String, Object> assocA = new HashMap<>();
        assocA.put(Constants.NAME, "ThemeA");
        assocA.put(Constants.IDENTIFIER, "themeIdA");
        Map<String, Object> assocB = new HashMap<>();
        assocB.put(Constants.NAME, "ThemeB");
        assocB.put(Constants.IDENTIFIER, "themeIdB");
        Map<String, Object> assocB2 = new HashMap<>();
        assocB2.put(Constants.NAME, "ThemeB");
        assocB2.put(Constants.IDENTIFIER, "themeIdB2");
        Map<String, Object> assocB3 = new HashMap<>();
        assocB3.put(Constants.NAME, "ThemeB");
        assocB3.put(Constants.IDENTIFIER, "themeIdB3");

        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "Area1");
        areaTerm.put(Constants.ASSOCIATIONS, Arrays.asList(assocA, assocB, assocB2, assocB3));
        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put("code", "competencyarea");
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));

        Map<String, Object> subA = new HashMap<>();
        subA.put("name", "SubA");
        Map<String, Object> themeTermA = new HashMap<>();
        themeTermA.put(Constants.IDENTIFIER, "themeIdA");
        themeTermA.put(Constants.ASSOCIATIONS, Collections.singletonList(subA));

        Map<String, Object> subB = new HashMap<>();
        subB.put("name", "SubB");
        Map<String, Object> themeTermB = new HashMap<>();
        themeTermB.put(Constants.IDENTIFIER, "themeIdB");
        themeTermB.put(Constants.ASSOCIATIONS, Collections.singletonList(subB));

        Map<String, Object> subC = new HashMap<>();
        subC.put("name", "SubC");
        Map<String, Object> themeTermB2 = new HashMap<>();
        themeTermB2.put(Constants.IDENTIFIER, "themeIdB2");
        themeTermB2.put(Constants.ASSOCIATIONS, Collections.singletonList(subC));

        Map<String, Object> subC2 = new HashMap<>();
        subC2.put("name", "SubC");
        Map<String, Object> themeTermB3 = new HashMap<>();
        themeTermB3.put(Constants.IDENTIFIER, "themeIdB3");
        themeTermB3.put(Constants.ASSOCIATIONS, Collections.singletonList(subC2));

        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put("code", "theme");
        themeCategory.put(Constants.TERMS, Arrays.asList(themeTermA, themeTermB, themeTermB2, themeTermB3));

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(areaCategory);
        categories.add(themeCategory);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(wrapFrameworkResponse(categories));

        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Reference");
            invokePrivate("populateReferenceSheetCompetency", new Class<?>[]{Sheet.class}, sheet);
            assertEquals(3, sheet.getPhysicalNumberOfRows());
        }
    }

    // ================= createHeaderRowForYourWorkBook: column width branch =================

    @Test
    void createHeaderRowForYourWorkBook_longHeaderText_skipsMinWidthOverride() throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            String longHeader = "This header text is intentionally long enough to exceed the forty character minimum width threshold";
            invokePrivate("createHeaderRowForYourWorkBook", new Class<?>[]{Sheet.class, String[].class},
                    sheet, new String[]{longHeader});
            assertNotNull(sheet.getRow(0));
        }
    }

    // ================= createOrUpdateNamedRangesSheet / dropdown branches =================

    @Test
    void setUpDropdowns_existingEmptyNamedRangesSheet_doesNotThrow() throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet yourWorkspaceSheet = workbook.createSheet("YourWorkspace");
            Sheet referenceSheetCompetency = workbook.createSheet("Reference");
            Sheet orgDesignationMasterSheet = workbook.createSheet("Master");

            Row refHeader = referenceSheetCompetency.createRow(0);
            refHeader.createCell(0).setCellValue("Competency Area");
            refHeader.createCell(1).setCellValue("Competency Theme");
            refHeader.createCell(2).setCellValue("Competency SubTheme");
            Row refRow = referenceSheetCompetency.createRow(1);
            refRow.createCell(0).setCellValue("Area1");
            refRow.createCell(1).setCellValue("Theme1");
            refRow.createCell(2).setCellValue("SubTheme1");

            Row masterHeader = orgDesignationMasterSheet.createRow(0);
            masterHeader.createCell(0).setCellValue("Designation");

            Row workspaceHeader = yourWorkspaceSheet.createRow(0);
            workspaceHeader.createCell(0).setCellValue("Designation");

            // Pre-create an EMPTY "NamedRanges" sheet (no rows at all), so lastRowNum <= 0
            // and the row-clearing loop body is skipped entirely.
            workbook.createSheet("NamedRanges");

            service.setUpDropdowns(workbook, yourWorkspaceSheet, orgDesignationMasterSheet, referenceSheetCompetency);
            assertNotNull(workbook.getSheet("NamedRanges"));
        }
    }

    @Test
    void setUpDropdowns_referenceSheetHasNullRow_skipsGracefully() throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet yourWorkspaceSheet = workbook.createSheet("YourWorkspace");
            Sheet referenceSheetCompetency = workbook.createSheet("Reference");
            Sheet orgDesignationMasterSheet = workbook.createSheet("Master");

            Row refHeader = referenceSheetCompetency.createRow(0);
            refHeader.createCell(0).setCellValue("Competency Area");
            refHeader.createCell(1).setCellValue("Competency Theme");
            refHeader.createCell(2).setCellValue("Competency SubTheme");
            // Row index 1 intentionally left uncreated (null) to exercise the "row == null" skip.
            Row refRow2 = referenceSheetCompetency.createRow(2);
            refRow2.createCell(0).setCellValue("Area1");
            refRow2.createCell(1).setCellValue("Theme1");
            refRow2.createCell(2).setCellValue("SubTheme1");

            Row masterHeader = orgDesignationMasterSheet.createRow(0);
            masterHeader.createCell(0).setCellValue("Designation");

            Row workspaceHeader = yourWorkspaceSheet.createRow(0);
            workspaceHeader.createCell(0).setCellValue("Designation");

            service.setUpDropdowns(workbook, yourWorkspaceSheet, orgDesignationMasterSheet, referenceSheetCompetency);
            assertNotNull(workbook.getSheet("NamedRanges"));
        }
    }

    @Test
    void setUpDropdowns_workspaceSheetHasDataRows_usesActualLastRow() throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet yourWorkspaceSheet = workbook.createSheet("YourWorkspace");
            Sheet referenceSheetCompetency = workbook.createSheet("Reference");
            Sheet orgDesignationMasterSheet = workbook.createSheet("Master");

            Row refHeader = referenceSheetCompetency.createRow(0);
            refHeader.createCell(0).setCellValue("Competency Area");
            refHeader.createCell(1).setCellValue("Competency Theme");
            refHeader.createCell(2).setCellValue("Competency SubTheme");
            Row refRow = referenceSheetCompetency.createRow(1);
            refRow.createCell(0).setCellValue("Area1");
            refRow.createCell(1).setCellValue("Theme1");
            refRow.createCell(2).setCellValue("SubTheme1");

            Row masterHeader = orgDesignationMasterSheet.createRow(0);
            masterHeader.createCell(0).setCellValue("Designation");

            Row workspaceHeader = yourWorkspaceSheet.createRow(0);
            workspaceHeader.createCell(0).setCellValue("Designation");
            Row workspaceDataRow = yourWorkspaceSheet.createRow(1);
            workspaceDataRow.createCell(0).setCellValue("Designation1");

            service.setUpDropdowns(workbook, yourWorkspaceSheet, orgDesignationMasterSheet, referenceSheetCompetency);
            assertNotNull(workbook.getSheet("NamedRanges"));
        }
    }

    // ================= getBulkUploadDetailsForCompetencyDesignationMapping: extra branches =================

    @Test
    void getBulkUploadDetails_blankOrgIdStillSucceeds() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "rootOrg1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.getBulkUploadDetailsForCompetencyDesignationMapping("", "rootOrg1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void getBulkUploadDetails_nullRecordsList_countIsZero() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "rootOrg1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList())).thenReturn(null);

        SBApiResponse response = service.getBulkUploadDetailsForCompetencyDesignationMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(0, response.getResult().get(Constants.COUNT));
    }

    // ================= validateUserOrgId: MDO org-match branch (via downloadFile) =================

    @Test
    void downloadFile_mdoOrgIdMatchWithoutSpvChannel_succeeds() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "rootOrg1");
            info.put(Constants.CHANNEL, "someOtherChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        String fileName = "mdo-match-" + System.nanoTime() + ".xlsx";
        writeLocalFile(fileName, "dummy content".getBytes());

        ResponseEntity<Resource> response = service.downloadFile(fileName, "rootOrg1", "token");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    // ================= validateCompetencyHierarchy: additional false branches =================

    @Test
    @SuppressWarnings("unchecked")
    void validateCompetencyHierarchy_areaCategoryMissing_returnsEmptyResult() throws Exception {
        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.COMPETENCY_AREA_NAME, "Area1");
        infoMap.put(Constants.COMPETENCY_THEME_NAME, "Theme1");
        infoMap.put(Constants.COMPETENCY_SUB_THEME_NAME, "SubTheme1");

        Map<String, Object> themeTerm = new HashMap<>();
        themeTerm.put(Constants.IDENTIFIER, "themeId1");
        themeTerm.put(Constants.NAME, "Theme1");
        themeTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());
        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put("code", "theme");
        themeCategory.put(Constants.TERMS, Collections.singletonList(themeTerm));
        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(themeCategory);

        Map<String, Object> result = (Map<String, Object>) invokePrivate(
                "validateCompetencyHierarchy", new Class<?>[]{Map.class, List.class},
                infoMap, categories);

        assertTrue(result.isEmpty());
    }

    @Test
    @SuppressWarnings("unchecked")
    void validateCompetencyHierarchy_themeCategoryMissing_returnsEmptyResult() throws Exception {
        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.COMPETENCY_AREA_NAME, "Area1");
        infoMap.put(Constants.COMPETENCY_THEME_NAME, "Theme1");
        infoMap.put(Constants.COMPETENCY_SUB_THEME_NAME, "SubTheme1");

        Map<String, Object> areaTerm = new HashMap<>();
        areaTerm.put(Constants.NAME, "Area1");
        areaTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());
        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put("code", "competencyarea");
        areaCategory.put(Constants.TERMS, Collections.singletonList(areaTerm));
        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(areaCategory);

        Map<String, Object> result = (Map<String, Object>) invokePrivate(
                "validateCompetencyHierarchy", new Class<?>[]{Map.class, List.class},
                infoMap, categories);

        assertTrue(result.isEmpty());
    }

    @Test
    @SuppressWarnings("unchecked")
    void validateCompetencyHierarchy_areaTermsEmpty_returnsEmptyResult() throws Exception {
        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.COMPETENCY_AREA_NAME, "Area1");
        infoMap.put(Constants.COMPETENCY_THEME_NAME, "Theme1");
        infoMap.put(Constants.COMPETENCY_SUB_THEME_NAME, "SubTheme1");

        Map<String, Object> themeTerm = new HashMap<>();
        themeTerm.put(Constants.IDENTIFIER, "themeId1");
        themeTerm.put(Constants.NAME, "Theme1");
        themeTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());
        Map<String, Object> themeCategory = new HashMap<>();
        themeCategory.put("code", "theme");
        themeCategory.put(Constants.TERMS, Collections.singletonList(themeTerm));

        Map<String, Object> areaCategory = new HashMap<>();
        areaCategory.put("code", "competencyarea");
        areaCategory.put(Constants.TERMS, new ArrayList<>());

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(areaCategory);
        categories.add(themeCategory);

        Map<String, Object> result = (Map<String, Object>) invokePrivate(
                "validateCompetencyHierarchy", new Class<?>[]{Map.class, List.class},
                infoMap, categories);

        assertTrue(result.isEmpty());
    }

    // ================= createFrameworkTerm/updateFrameworkTerm/publishFramework: null-response branches =================

    @Test
    void addUpdateDesignationCompetencyMapping_subThemeCreationNullResponse_addsError() throws Exception {
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(null);

        Map<String, Object> searchCompetencySubTheme = new HashMap<>();
        searchCompetencySubTheme.put(Constants.IDENTIFIER, "subThemeId1");
        searchCompetencySubTheme.put(Constants.NAME, "SubTheme1");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.SEARCH_COMPETENCY_SUB_THEMES, searchCompetencySubTheme);

        Map<String, Object> designationObject = new HashMap<>();
        designationObject.put(Constants.CODE, "designationCode1");
        designationObject.put(Constants.ASSOCIATIONS, new ArrayList<>());

        List<String> invalidErrList = new ArrayList<>();

        invokePrivate("addUpdateDesignationCompetencyMapping",
                new Class<?>[]{String.class, Map.class, Map.class, List.class, boolean.class, Map.class, String.class},
                "fwk123", infoMap, designationObject, invalidErrList, false, null, "org1");

        assertTrue(invalidErrList.contains("Issue while adding the subTheme to the framework for competency theme."));
    }

    @Test
    void addUpdateDesignationCompetencyMapping_associationUpdateNullResponse_addsError() throws Exception {
        Map<String, Object> genericResult = new HashMap<>();
        genericResult.put("node_id", new ArrayList<>(Collections.singletonList("abc_code123")));
        Map<String, Object> createSuccessResponse = new HashMap<>();
        createSuccessResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        createSuccessResponse.put(Constants.RESULT, genericResult);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(createSuccessResponse);
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(null);

        Map<String, Object> searchCompetencySubTheme = new HashMap<>();
        searchCompetencySubTheme.put(Constants.IDENTIFIER, "subThemeId1");
        searchCompetencySubTheme.put(Constants.NAME, "SubTheme1");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.SEARCH_COMPETENCY_SUB_THEMES, searchCompetencySubTheme);

        Map<String, Object> competencyTheme = new HashMap<>();
        competencyTheme.put(Constants.CODE, "themeCode1");

        Map<String, Object> designationObject = new HashMap<>();
        designationObject.put(Constants.CODE, "designationCode1");
        designationObject.put(Constants.ASSOCIATIONS, new ArrayList<>());

        List<String> invalidErrList = new ArrayList<>();

        invokePrivate("addUpdateDesignationCompetencyMapping",
                new Class<?>[]{String.class, Map.class, Map.class, List.class, boolean.class, Map.class, String.class},
                "fwk123", infoMap, designationObject, invalidErrList, false, competencyTheme, "org1");

        assertTrue(invalidErrList.contains("Issue while adding the associations to the framework for theme."));
    }

    @Test
    void addUpdateDesignationCompetencyMapping_publishNullResponse_addsError() throws Exception {
        Map<String, Object> genericResult = new HashMap<>();
        genericResult.put("node_id", Collections.singletonList("abc_code123"));
        Map<String, Object> successResponse = new HashMap<>();
        successResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        successResponse.put(Constants.RESULT, genericResult);

        doAnswer(invocation -> {
            String url = invocation.getArgument(0);
            if (url.contains("/framework/publish")) {
                return null;
            }
            return successResponse;
        }).when(outboundRequestHandler).fetchResultUsingPost(anyString(), any(), any());
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(successResponse);

        Map<String, Object> searchCompetencySubTheme = new HashMap<>();
        searchCompetencySubTheme.put(Constants.IDENTIFIER, "subThemeId1");
        searchCompetencySubTheme.put(Constants.NAME, "SubTheme1");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.SEARCH_COMPETENCY_SUB_THEMES, searchCompetencySubTheme);

        Map<String, Object> competencyTheme = new HashMap<>();
        competencyTheme.put(Constants.CODE, "themeCode1");

        Map<String, Object> designationObject = new HashMap<>();
        designationObject.put(Constants.CODE, "designationCode1");
        designationObject.put(Constants.ASSOCIATIONS, new ArrayList<>());

        List<String> invalidErrList = new ArrayList<>();

        invokePrivate("addUpdateDesignationCompetencyMapping",
                new Class<?>[]{String.class, Map.class, Map.class, List.class, boolean.class, Map.class, String.class},
                "fwk123", infoMap, designationObject, invalidErrList, false, competencyTheme, "org1");

        assertTrue(invalidErrList.contains("Issue while publish the framework."));
    }

    // ================= processBulkUpload: previously unreached designation/competency chain branches =================

    private List<Map<String, Object>> orgFrameworkCategoriesForDesignationChain(
            List<Map<String, Object>> designationAssociations, List<Map<String, Object>> competencyTerms) {
        Map<String, Object> d1 = new HashMap<>();
        d1.put(Constants.NAME, "Designation1");
        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(d1));
        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", "org");
        orgCategory.put(Constants.TERMS, Collections.singletonList(orgTerm));

        Map<String, Object> competencyCategory = new HashMap<>();
        competencyCategory.put("code", "competency");
        competencyCategory.put(Constants.TERMS, competencyTerms);

        Map<String, Object> designationTerm = new HashMap<>();
        designationTerm.put(Constants.NAME, "Designation1");
        designationTerm.put(Constants.CODE, "desigCode1");
        designationTerm.put(Constants.ASSOCIATIONS, designationAssociations);
        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", "designation");
        designationCategory.put(Constants.TERMS, Collections.singletonList(designationTerm));

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(orgCategory);
        categories.add(designationCategory);
        categories.add(competencyCategory);
        return categories;
    }

    private void assertSawStatus(String expectedStatus) {
        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawExpected = captor.getAllValues().stream()
                .anyMatch(m -> expectedStatus.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawExpected);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_subThemeNotFoundInAssociations_createsNewSubTheme() throws Exception {
        Map<String, Object> additionalProps = new HashMap<>();
        Map<String, Object> competencyAreaRef = new HashMap<>();
        competencyAreaRef.put(Constants.NAME, "Area1");
        additionalProps.put(Constants.COMPETENCY_AREA, competencyAreaRef);
        Map<String, Object> themeAssoc = new HashMap<>();
        themeAssoc.put(Constants.NAME, "Theme1");
        themeAssoc.put(Constants.IDENTIFIER, "themeAssocId1");
        themeAssoc.put(Constants.ADDITIONAL_PROPERTIES, additionalProps);
        List<Map<String, Object>> designationAssociations = Collections.singletonList(themeAssoc);

        Map<String, Object> otherSubTheme = new HashMap<>();
        otherSubTheme.put(Constants.NAME, "OtherSubTheme");
        Map<String, Object> competencyTerm = new HashMap<>();
        competencyTerm.put(Constants.IDENTIFIER, "themeAssocId1");
        competencyTerm.put(Constants.CODE, "compThemeCode1");
        competencyTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(otherSubTheme));
        List<Map<String, Object>> competencyTerms = Collections.singletonList(competencyTerm);

        stubFrameworkCalls(orgFrameworkCategoriesForDesignationChain(designationAssociations, competencyTerms));
        stubGenericTermSuccessWithMutableNodeIds();

        String fileName = "subtheme-notfound-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        assertSawStatus(Constants.SUCCESSFUL);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_competencyTermIdentifierMismatch_createsNewSubTheme() throws Exception {
        Map<String, Object> additionalProps = new HashMap<>();
        Map<String, Object> competencyAreaRef = new HashMap<>();
        competencyAreaRef.put(Constants.NAME, "Area1");
        additionalProps.put(Constants.COMPETENCY_AREA, competencyAreaRef);
        Map<String, Object> themeAssoc = new HashMap<>();
        themeAssoc.put(Constants.NAME, "Theme1");
        themeAssoc.put(Constants.IDENTIFIER, "themeAssocId1");
        themeAssoc.put(Constants.ADDITIONAL_PROPERTIES, additionalProps);
        List<Map<String, Object>> designationAssociations = Collections.singletonList(themeAssoc);

        Map<String, Object> competencyTerm = new HashMap<>();
        competencyTerm.put(Constants.IDENTIFIER, "someOtherIdentifier");
        competencyTerm.put(Constants.CODE, "compThemeCode1");
        competencyTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());
        List<Map<String, Object>> competencyTerms = Collections.singletonList(competencyTerm);

        stubFrameworkCalls(orgFrameworkCategoriesForDesignationChain(designationAssociations, competencyTerms));
        stubGenericTermSuccessWithMutableNodeIds();

        String fileName = "competency-term-mismatch-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        assertSawStatus(Constants.SUCCESSFUL);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_competencyTermsEmpty_createsNewSubTheme() throws Exception {
        Map<String, Object> additionalProps = new HashMap<>();
        Map<String, Object> competencyAreaRef = new HashMap<>();
        competencyAreaRef.put(Constants.NAME, "Area1");
        additionalProps.put(Constants.COMPETENCY_AREA, competencyAreaRef);
        Map<String, Object> themeAssoc = new HashMap<>();
        themeAssoc.put(Constants.NAME, "Theme1");
        themeAssoc.put(Constants.IDENTIFIER, "themeAssocId1");
        themeAssoc.put(Constants.ADDITIONAL_PROPERTIES, additionalProps);
        List<Map<String, Object>> designationAssociations = Collections.singletonList(themeAssoc);

        stubFrameworkCalls(orgFrameworkCategoriesForDesignationChain(designationAssociations, new ArrayList<>()));
        stubGenericTermSuccessWithMutableNodeIds();

        String fileName = "competency-terms-empty-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        assertSawStatus(Constants.SUCCESSFUL);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_themeAssociatedWithDifferentArea_createsNewSubTheme() throws Exception {
        Map<String, Object> additionalProps = new HashMap<>();
        Map<String, Object> competencyAreaRef = new HashMap<>();
        competencyAreaRef.put(Constants.NAME, "DifferentArea");
        additionalProps.put(Constants.COMPETENCY_AREA, competencyAreaRef);
        Map<String, Object> themeAssoc = new HashMap<>();
        themeAssoc.put(Constants.NAME, "Theme1");
        themeAssoc.put(Constants.IDENTIFIER, "themeAssocId1");
        themeAssoc.put(Constants.ADDITIONAL_PROPERTIES, additionalProps);
        List<Map<String, Object>> designationAssociations = Collections.singletonList(themeAssoc);

        stubFrameworkCalls(orgFrameworkCategoriesForDesignationChain(designationAssociations, new ArrayList<>()));
        stubGenericTermSuccessWithMutableNodeIds();

        String fileName = "theme-different-area-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        assertSawStatus(Constants.SUCCESSFUL);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_themeAssociationMissingAdditionalProperties_createsNewSubTheme() throws Exception {
        Map<String, Object> themeAssoc = new HashMap<>();
        themeAssoc.put(Constants.NAME, "Theme1");
        themeAssoc.put(Constants.IDENTIFIER, "themeAssocId1");
        // Intentionally no ADDITIONAL_PROPERTIES key.
        List<Map<String, Object>> designationAssociations = Collections.singletonList(themeAssoc);

        stubFrameworkCalls(orgFrameworkCategoriesForDesignationChain(designationAssociations, new ArrayList<>()));
        stubGenericTermSuccessWithMutableNodeIds();

        String fileName = "theme-missing-additional-props-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        assertSawStatus(Constants.SUCCESSFUL);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_themeNameMismatchInDesignationAssociations_createsNewTheme() throws Exception {
        Map<String, Object> themeAssoc = new HashMap<>();
        themeAssoc.put(Constants.NAME, "DifferentThemeName");
        themeAssoc.put(Constants.IDENTIFIER, "themeAssocId1");
        List<Map<String, Object>> designationAssociations = Collections.singletonList(themeAssoc);

        stubFrameworkCalls(orgFrameworkCategoriesForDesignationChain(designationAssociations, new ArrayList<>()));
        stubGenericTermSuccessWithMutableNodeIds();

        String fileName = "theme-name-mismatch-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        assertSawStatus(Constants.SUCCESSFUL);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_designationAssociationsEmpty_createsNewTheme() throws Exception {
        stubFrameworkCalls(orgFrameworkCategoriesForDesignationChain(new ArrayList<>(), new ArrayList<>()));
        stubGenericTermSuccess();

        String fileName = "designation-associations-empty-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        assertSawStatus(Constants.SUCCESSFUL);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_designationNameMismatchInFramework_resultsInFailure() throws Exception {
        Map<String, Object> d1 = new HashMap<>();
        d1.put(Constants.NAME, "Designation1");
        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(d1));
        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", "org");
        orgCategory.put(Constants.TERMS, Collections.singletonList(orgTerm));

        Map<String, Object> designationTerm = new HashMap<>();
        designationTerm.put(Constants.NAME, "SomeOtherDesignationName");
        designationTerm.put(Constants.CODE, "desigCode1");
        designationTerm.put(Constants.ASSOCIATIONS, new ArrayList<>());
        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", "designation");
        designationCategory.put(Constants.TERMS, Collections.singletonList(designationTerm));

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(orgCategory);
        categories.add(designationCategory);

        stubFrameworkCalls(categories);
        String fileName = "designation-name-mismatch-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        assertSawStatus(Constants.FAILED_UPPERCASE);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_designationTermsEmpty_resultsInFailure() throws Exception {
        Map<String, Object> d1 = new HashMap<>();
        d1.put(Constants.NAME, "Designation1");
        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(d1));
        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", "org");
        orgCategory.put(Constants.TERMS, Collections.singletonList(orgTerm));

        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", "designation");
        designationCategory.put(Constants.TERMS, new ArrayList<>());

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(orgCategory);
        categories.add(designationCategory);

        stubFrameworkCalls(categories);
        String fileName = "designation-terms-empty-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        assertSawStatus(Constants.FAILED_UPPERCASE);
    }

    @Test
    void initiateCompetencyDesignationBulkUploadProcess_designationCategoryMissing_resultsInFailure() throws Exception {
        Map<String, Object> d1 = new HashMap<>();
        d1.put(Constants.NAME, "Designation1");
        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.ASSOCIATIONS, Collections.singletonList(d1));
        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", "org");
        orgCategory.put(Constants.TERMS, Collections.singletonList(orgTerm));

        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(orgCategory);

        stubFrameworkCalls(categories);
        String fileName = "designation-category-missing-" + System.nanoTime() + ".xlsx";
        byte[] bytes = buildCompetencyXlsx(Collections.singletonList(
                new String[]{"Designation1", "Area1", "Theme1", "SubTheme1"}));
        writeLocalFile(fileName, bytes);
        String message = kafkaMessageJson(fileName, "fwk123", "rootOrg1");

        service.initiateCompetencyDesignationBulkUploadProcess(message);

        assertSawStatus(Constants.FAILED_UPPERCASE);
    }
}
