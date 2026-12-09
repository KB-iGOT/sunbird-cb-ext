package org.sunbird.org.service;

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
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.core.producer.Producer;
import org.sunbird.storage.service.StorageServiceImpl;
import org.sunbird.user.service.UserUtilityService;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrgDesignationMappingServiceImplTest {

    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandler;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private StorageServiceImpl storageService;
    @Mock private Producer kafkaProducer;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private UserUtilityService userUtilityService;
    @Mock private RedisCacheMgr redisCache;
    @Mock private IndexerService indexerService;
    @Mock private org.elasticsearch.client.RestHighLevelClient esClient;

    private OrgDesignationMappingServiceImpl service;
    private File tempUploadFile;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new OrgDesignationMappingServiceImpl(outboundRequestHandler, serverProperties, storageService,
                kafkaProducer, cassandraOperation, new ObjectMapper(), accessTokenValidator, userUtilityService,
                redisCache, indexerService, esClient);

        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        when(serverProperties.getOrgDesignationBulkUploadContainerName()).thenReturn("container");
        when(serverProperties.getOrgDesignationBulkUploadTopic()).thenReturn("org-designation-topic");
        when(serverProperties.getMaximumRowAllowedForDesignationUpload()).thenReturn(100);
        when(serverProperties.getDesignationBulkUploadStatusFields()).thenReturn(new ArrayList<>());
        when(serverProperties.getBulkUploadCompetencyYourWorkSpaceName()).thenReturn("YourWorkspace");
        when(serverProperties.getSampleFileMasterDesignationWorkSpaceName()).thenReturn("Master");
        when(serverProperties.getSampleBulkUploadCompetencyDesignationFileName()).thenReturn("sample.xlsx");
        when(serverProperties.getSearchDesignationResultSize()).thenReturn(100);
        when(serverProperties.getDesignationIndexName()).thenReturn("designation-index");
        when(serverProperties.getRedisMasterDataReadTimeOut()).thenReturn(600);
        when(serverProperties.getBulkUploadThresholdValue()).thenReturn(1);
        when(serverProperties.getSbApiKey()).thenReturn("api-key");
        when(serverProperties.getKmBaseHost()).thenReturn("http://km-host");
        when(serverProperties.getKmFrameWorkPath()).thenReturn("/framework");
        when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        when(serverProperties.getKmFrameworkTermUpdatePath()).thenReturn("/term/update");
        when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
        when(serverProperties.getCloudContainerName()).thenReturn("cloudContainer");
    }

    @AfterEach
    void tearDown() {
        if (tempUploadFile != null && tempUploadFile.exists()) {
            tempUploadFile.delete();
        }
    }


    private byte[] buildXlsxWithRows(int dataRowCount) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Designation");
            for (int i = 1; i <= dataRowCount; i++) {
                Row row = sheet.createRow(i);
                row.createCell(0).setCellValue("Designation" + i);
            }
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            workbook.write(bos);
            return bos.toByteArray();
        }
    }

    private void stubUserOrgMatch(String rootOrgId, String channel) {
        doAnswer(invocation -> {
            List<String> userIds = invocation.getArgument(0);
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            for (String userId : userIds) {
                Map<String, String> info = new HashMap<>();
                info.put(Constants.ROOT_ORG_ID, rootOrgId);
                info.put(Constants.CHANNEL, channel);
                info.put(Constants.USER_ID, userId);
                info.put(Constants.FIRSTNAME, "John");
                userInfoMap.put(userId, info);
            }
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());
    }

    // ---------- getSampleFileForOrgDesignationMapping ----------

    @Test
    void getSampleFile_success() {
        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA))
                .thenReturn("[{\"designation\":\"Manager\"}]");

        ResponseEntity<?> response = service.getSampleFileForOrgDesignationMapping("org1", "token", "fwk1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void getSampleFile_emptyMasterDataReturnsInternalServerError() {
        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("[]");

        ResponseEntity<?> response = service.getSampleFileForOrgDesignationMapping("org1", "token", "fwk1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void getSampleFile_cacheMissFetchesFromElasticsearchScrollAndCaches() throws Exception {
        // Cache miss forces the Elasticsearch scroll-search code path.
        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn(null);
        when(serverProperties.getSearchDesignationResultSize()).thenReturn(100);

        org.elasticsearch.search.SearchHit hit = org.mockito.Mockito.mock(org.elasticsearch.search.SearchHit.class);
        Map<String, Object> source = new HashMap<>();
        source.put(Constants.STATUS, "Active");
        source.put(Constants.DESIGNATION, "Manager");
        when(hit.getSourceAsMap()).thenReturn(source);

        org.elasticsearch.search.SearchHits firstHits = org.mockito.Mockito.mock(org.elasticsearch.search.SearchHits.class);
        when(firstHits.getHits()).thenReturn(new org.elasticsearch.search.SearchHit[]{hit});
        when(firstHits.getTotalHits()).thenReturn(1L);

        org.elasticsearch.search.SearchHits emptyHits = org.mockito.Mockito.mock(org.elasticsearch.search.SearchHits.class);
        when(emptyHits.getHits()).thenReturn(new org.elasticsearch.search.SearchHit[]{});

        org.elasticsearch.action.search.SearchResponse firstResponse = org.mockito.Mockito.mock(org.elasticsearch.action.search.SearchResponse.class);
        when(firstResponse.getScrollId()).thenReturn("scroll-1");
        when(firstResponse.getHits()).thenReturn(firstHits);

        org.elasticsearch.action.search.SearchResponse scrollResponse = org.mockito.Mockito.mock(org.elasticsearch.action.search.SearchResponse.class);
        when(scrollResponse.getScrollId()).thenReturn("scroll-2");
        when(scrollResponse.getHits()).thenReturn(emptyHits);

        when(esClient.search(org.mockito.ArgumentMatchers.any(org.elasticsearch.action.search.SearchRequest.class),
                org.mockito.ArgumentMatchers.eq(org.elasticsearch.client.RequestOptions.DEFAULT))).thenReturn(firstResponse);
        when(esClient.scroll(org.mockito.ArgumentMatchers.any(org.elasticsearch.action.search.SearchScrollRequest.class),
                org.mockito.ArgumentMatchers.eq(org.elasticsearch.client.RequestOptions.DEFAULT))).thenReturn(scrollResponse);

        ResponseEntity<?> response = service.getSampleFileForOrgDesignationMapping("org1", "token", "fwk1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(redisCache).putCache(org.mockito.ArgumentMatchers.eq(Constants.DESIGNATION_MASTER_DATA), anyList(), org.mockito.ArgumentMatchers.anyInt());
    }

    @Test
    void getSampleFile_cacheMissElasticsearchThrowsStillHandledGracefully() throws Exception {
        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("");
        when(esClient.search(org.mockito.ArgumentMatchers.any(org.elasticsearch.action.search.SearchRequest.class),
                org.mockito.ArgumentMatchers.eq(org.elasticsearch.client.RequestOptions.DEFAULT)))
                .thenThrow(new java.io.IOException("es down"));

        ResponseEntity<?> response = service.getSampleFileForOrgDesignationMapping("org1", "token", "fwk1");

        // No records could be fetched, so populateDesignationMaster() throws and the
        // outer catch returns INTERNAL_SERVER_ERROR.
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------- bulkUploadDesignationMapping ----------

    @Test
    void bulkUploadDesignationMapping_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", new byte[0]);

        SBApiResponse response = service.bulkUploadDesignationMapping(file, "rootOrg1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadDesignationMapping_unauthorizedOrgReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("someOtherOrg", "someOtherChannel");
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", new byte[0]);

        SBApiResponse response = service.bulkUploadDesignationMapping(file, "rootOrg1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadDesignationMapping_fileAlreadyProcessingReturnsTooManyRequests() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("org1", "spvChannel");
        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> rec = new HashMap<>();
        rec.put(Constants.STATUS, Constants.STATUS_IN_PROGRESS_UPPERCASE);
        existing.add(rec);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existing);
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", new byte[0]);

        SBApiResponse response = service.bulkUploadDesignationMapping(file, "rootOrg1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadDesignationMapping_exceedsRowLimitReturnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("org1", "spvChannel");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        when(serverProperties.getMaximumRowAllowedForDesignationUpload()).thenReturn(1);
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxWithRows(3));

        SBApiResponse response = service.bulkUploadDesignationMapping(file, "rootOrg1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadDesignationMapping_uploadFailureReturnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("org1", "spvChannel");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxWithRows(1));

        SBApiResponse failedUpload = new SBApiResponse();
        failedUpload.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failedUpload.getParams().setErrmsg("storage unavailable");
        when(storageService.uploadFile(any(), anyString())).thenReturn(failedUpload);

        SBApiResponse response = service.bulkUploadDesignationMapping(file, "rootOrg1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadDesignationMapping_insertFailureReturnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("org1", "spvChannel");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxWithRows(1));

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.xlsx");
        successUpload.getResult().put(Constants.URL, "http://storage/data.xlsx");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        SBApiResponse response = service.bulkUploadDesignationMapping(file, "rootOrg1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadDesignationMapping_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("org1", "spvChannel");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", buildXlsxWithRows(1));

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.xlsx");
        successUpload.getResult().put(Constants.URL, "http://storage/data.xlsx");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        SBApiResponse response = service.bulkUploadDesignationMapping(file, "rootOrg1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(kafkaProducer).pushWithKey(anyString(), any(), anyString());
    }

    @Test
    void bulkUploadDesignationMapping_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", new byte[0]);

        SBApiResponse response = service.bulkUploadDesignationMapping(file, "rootOrg1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- getBulkUploadDetailsForOrgDesignationMapping ----------

    @Test
    void getBulkUploadDetails_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getBulkUploadDetails_unauthorizedOrgReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("someOtherOrg", "someOtherChannel");

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getBulkUploadDetails_successWithOrgId() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("rootOrg1", "spvChannel");

        List<Map<String, Object>> records = new ArrayList<>();
        Map<String, Object> rec = new HashMap<>();
        rec.put(Constants.CREATED_BY, "user1");
        records.add(rec);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList())).thenReturn(records);

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBulkUploadDetails_successWithoutOrgIdAndEmptyList() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("rootOrg1", "spvChannel");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("", "rootOrg1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(0, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBulkUploadDetails_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "rootOrg1", "token");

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
        stubUserOrgMatch("someOtherOrg", "someOtherChannel");

        ResponseEntity<org.springframework.core.io.Resource> response =
                service.downloadFile("report.xlsx", "rootOrg1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFile_missingLocalFileReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("rootOrg1", "spvChannel");

        ResponseEntity<org.springframework.core.io.Resource> response =
                service.downloadFile("nonexistent-report-" + System.nanoTime() + ".xlsx", "rootOrg1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void downloadFile_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("rootOrg1", "spvChannel");

        String fileName = "download-success-" + System.nanoTime() + ".xlsx";
        tempUploadFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        tempUploadFile.getParentFile().mkdirs();
        try (FileOutputStream fos = new FileOutputStream(tempUploadFile)) {
            fos.write("sample content".getBytes());
        }

        ResponseEntity<org.springframework.core.io.Resource> response =
                service.downloadFile(fileName, "rootOrg1", "token");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    // ---------- initiateOrgDesignationBulkUploadProcess ----------

    @Test
    void initiateBulkUpload_invalidKafkaMessageDoesNothing() {
        Map<String, String> inputDataMap = new HashMap<>();
        String value = assertDoesNotThrow(() -> new ObjectMapper().writeValueAsString(inputDataMap));

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        verify(storageService, never()).downloadFile(anyString(), anyString());
    }

    @Test
    void initiateBulkUpload_malformedJsonIsHandledGracefully() {
        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess("not-a-json-value"));
    }

    @Test
    void initiateBulkUpload_fileNotPresentMarksFailed() throws Exception {
        Map<String, String> inputDataMap = buildValidKafkaInputMap("missing-file-" + System.nanoTime() + ".xlsx");
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        verify(storageService, never()).uploadFile(any(File.class), anyString(), anyString());
    }

    @Test
    void initiateBulkUpload_fullSuccessFlow() throws Exception {
        String fileName = "bulk-upload-success-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        // Master designation data served from redis cache.
        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA))
                .thenReturn("[{\"designation\":\"Manager\",\"id\":\"id-1\",\"description\":\"desc1\"}]");

        // User info for term creation.
        stubUserOrgMatch("org1", "spvChannel");

        // Framework term lookup (GET).
        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.STATUS, Constants.LIVE);
        orgTerm.put(Constants.CODE, "orgCode1");
        orgTerm.put(Constants.ASSOCIATIONS, new ArrayList<Map<String, Object>>());
        orgTerm.put(Constants.IDENTIFIER, "orgTermId1");
        orgTerm.put(Constants.NAME, "OrgTermName");

        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, Arrays.asList(orgTerm));

        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, new ArrayList<Map<String, Object>>());

        List<Map<String, Object>> categories = Arrays.asList(orgCategory, designationCategory);
        Map<String, Object> frameworkObject = new HashMap<>();
        frameworkObject.put(Constants.CATEGORIES, categories);
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.FRAMEWORK, frameworkObject);
        Map<String, Object> termFrameworkCompetencies = new HashMap<>();
        termFrameworkCompetencies.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(termFrameworkCompetencies);

        // Term create / publish (POST).
        Map<String, Object> postResult = new HashMap<>();
        postResult.put("node_id", Arrays.asList("assoc-1"));
        Map<String, Object> postResponse = new HashMap<>();
        postResponse.put(Constants.RESPONSE_CODE, "OK");
        postResponse.put(Constants.RESULT, postResult);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(postResponse);

        // Association update (PATCH).
        Map<String, Object> patchResponse = new HashMap<>();
        patchResponse.put(Constants.RESPONSE_CODE, "OK");
        patchResponse.put(Constants.RESULT, java.util.Collections.singletonMap("updated", "true"));
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(patchResponse);

        // Upload of processed file.
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        tempUploadFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        tempUploadFile.getParentFile().mkdirs();
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Designation");
            Row dataRow = sheet.createRow(1);
            dataRow.createCell(0).setCellValue("Manager");
            try (FileOutputStream fos = new FileOutputStream(tempUploadFile)) {
                workbook.write(fos);
            }
        }

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        verify(storageService).uploadFile(any(File.class), anyString(), anyString());
    }

    private Map<String, String> buildValidKafkaInputMap(String fileName) {
        Map<String, String> inputDataMap = new HashMap<>();
        inputDataMap.put(Constants.ROOT_ORG_ID, "org1");
        inputDataMap.put(Constants.IDENTIFIER, "id1");
        inputDataMap.put(Constants.FILE_NAME, fileName);
        inputDataMap.put(Constants.X_AUTH_TOKEN, "token1");
        inputDataMap.put(Constants.FRAMEWORK_ID, "fwk1");
        inputDataMap.put(Constants.CREATED_BY, "user1");
        return inputDataMap;
    }

    // ---------- updateDBStatusAtShutDown ----------

    @Test
    void updateDBStatusAtShutDown_invalidKafkaMessageDoesNothing() {
        Map<String, String> inputDataMap = new HashMap<>();
        String value = assertDoesNotThrow(() -> new ObjectMapper().writeValueAsString(inputDataMap));

        assertDoesNotThrow(() -> service.updateDBStatusAtShutDown(value));

        verify(cassandraOperation, never()).getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList());
    }

    @Test
    void updateDBStatusAtShutDown_malformedJsonIsHandledGracefully() {
        assertDoesNotThrow(() -> service.updateDBStatusAtShutDown("not-a-json-value"));
    }

    @Test
    void updateDBStatusAtShutDown_fileExistsUpdatesStatusToFailed() throws Exception {
        Map<String, String> inputDataMap = buildValidKafkaInputMap("some-file.xlsx");
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        List<Map<String, Object>> existing = new ArrayList<>();
        Map<String, Object> rec = new HashMap<>();
        rec.put(Constants.STATUS, Constants.STATUS_IN_PROGRESS_UPPERCASE);
        existing.add(rec);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existing);

        assertDoesNotThrow(() -> service.updateDBStatusAtShutDown(value));

        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void updateDBStatusAtShutDown_fileNotProcessingDoesNotUpdate() throws Exception {
        Map<String, String> inputDataMap = buildValidKafkaInputMap("some-file.xlsx");
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        assertDoesNotThrow(() -> service.updateDBStatusAtShutDown(value));

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    // ---------- updateOrgCompetencyDesignationMappingBulkUploadStatus ----------

    @Test
    void updateOrgCompetencyDesignationMappingBulkUploadStatus_success() {
        assertDoesNotThrow(() -> service.updateOrgCompetencyDesignationMappingBulkUploadStatus(
                "org1", "id1", Constants.SUCCESSFUL_UPPERCASE, 5, 5, 0));

        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void updateOrgCompetencyDesignationMappingBulkUploadStatus_exceptionIsSwallowed() {
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        assertDoesNotThrow(() -> service.updateOrgCompetencyDesignationMappingBulkUploadStatus(
                "org1", "id1", Constants.FAILED_UPPERCASE, 0, 0, 0));
    }

    // ---------- setUpDropdowns ----------

    @Test
    void setUpDropdowns_doesNotThrow() throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet yourWorkspaceSheet = workbook.createSheet("YourWorkspace");
            Sheet designationMasterSheet = workbook.createSheet("Master");
            Row header = designationMasterSheet.createRow(0);
            header.createCell(0).setCellValue("Designation");
            Row dataRow = designationMasterSheet.createRow(1);
            dataRow.createCell(0).setCellValue("Manager");

            assertDoesNotThrow(() -> service.setUpDropdowns(workbook, yourWorkspaceSheet, designationMasterSheet));
        }
    }

    // ================= additional coverage: reflection helper =================

    private Object invokePrivate(String methodName, Class<?>[] paramTypes, Object... args) throws Exception {
        java.lang.reflect.Method method = OrgDesignationMappingServiceImpl.class.getDeclaredMethod(methodName, paramTypes);
        method.setAccessible(true);
        return method.invoke(service, args);
    }

    // ================= getSampleFileForOrgDesignationMapping: ES scroll + clearScroll =================

    @Test
    void getSampleFile_cacheMissScrollContinuesAndClearScrollFails() throws Exception {
        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn(null);

        org.elasticsearch.search.SearchHit hit1 = org.mockito.Mockito.mock(org.elasticsearch.search.SearchHit.class);
        Map<String, Object> source1 = new HashMap<>();
        source1.put(Constants.STATUS, "Active");
        source1.put(Constants.DESIGNATION, "Manager");
        when(hit1.getSourceAsMap()).thenReturn(source1);

        org.elasticsearch.search.SearchHit hit2 = org.mockito.Mockito.mock(org.elasticsearch.search.SearchHit.class);
        Map<String, Object> source2 = new HashMap<>();
        source2.put(Constants.STATUS, "Active");
        source2.put(Constants.DESIGNATION, "Director");
        when(hit2.getSourceAsMap()).thenReturn(source2);

        org.elasticsearch.search.SearchHits firstHits = org.mockito.Mockito.mock(org.elasticsearch.search.SearchHits.class);
        when(firstHits.getHits()).thenReturn(new org.elasticsearch.search.SearchHit[]{hit1});
        when(firstHits.getTotalHits()).thenReturn(2L);

        org.elasticsearch.search.SearchHits secondHits = org.mockito.Mockito.mock(org.elasticsearch.search.SearchHits.class);
        when(secondHits.getHits()).thenReturn(new org.elasticsearch.search.SearchHit[]{hit2});

        org.elasticsearch.search.SearchHits emptyHits = org.mockito.Mockito.mock(org.elasticsearch.search.SearchHits.class);
        when(emptyHits.getHits()).thenReturn(new org.elasticsearch.search.SearchHit[]{});

        org.elasticsearch.action.search.SearchResponse firstResponse = org.mockito.Mockito.mock(org.elasticsearch.action.search.SearchResponse.class);
        when(firstResponse.getScrollId()).thenReturn("scroll-1");
        when(firstResponse.getHits()).thenReturn(firstHits);

        org.elasticsearch.action.search.SearchResponse secondResponse = org.mockito.Mockito.mock(org.elasticsearch.action.search.SearchResponse.class);
        when(secondResponse.getScrollId()).thenReturn("scroll-2");
        when(secondResponse.getHits()).thenReturn(secondHits);

        org.elasticsearch.action.search.SearchResponse thirdResponse = org.mockito.Mockito.mock(org.elasticsearch.action.search.SearchResponse.class);
        when(thirdResponse.getScrollId()).thenReturn("scroll-3");
        when(thirdResponse.getHits()).thenReturn(emptyHits);

        when(esClient.search(org.mockito.ArgumentMatchers.any(org.elasticsearch.action.search.SearchRequest.class),
                org.mockito.ArgumentMatchers.eq(org.elasticsearch.client.RequestOptions.DEFAULT))).thenReturn(firstResponse);
        when(esClient.scroll(org.mockito.ArgumentMatchers.any(org.elasticsearch.action.search.SearchScrollRequest.class),
                org.mockito.ArgumentMatchers.eq(org.elasticsearch.client.RequestOptions.DEFAULT)))
                .thenReturn(secondResponse)
                .thenReturn(thirdResponse);
        when(esClient.clearScroll(org.mockito.ArgumentMatchers.any(org.elasticsearch.action.search.ClearScrollRequest.class),
                org.mockito.ArgumentMatchers.eq(org.elasticsearch.client.RequestOptions.DEFAULT)))
                .thenThrow(new RuntimeException("clear scroll failed"));

        ResponseEntity<?> response = service.getSampleFileForOrgDesignationMapping("org1", "token", "fwk1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(redisCache).putCache(org.mockito.ArgumentMatchers.eq(Constants.DESIGNATION_MASTER_DATA), anyList(), org.mockito.ArgumentMatchers.anyInt());
    }

    @Test
    void getSampleFile_cacheHitWithMalformedJsonReturnsInternalServerError() {
        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("not-valid-json{");

        ResponseEntity<?> response = service.getSampleFileForOrgDesignationMapping("org1", "token", "fwk1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ================= processBulkUpload: getOrgAddedDesignation / getDesignationObject =================

    @Test
    void initiateBulkUpload_designationAlreadyPresentInOrgFramework_associationIdentifierUsedDirectly() throws Exception {
        String fileName = "designation-present-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("[]");
        stubUserOrgMatch("org1", "spvChannel");

        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.STATUS, Constants.LIVE);
        orgTerm.put(Constants.CODE, "orgCode1");
        orgTerm.put(Constants.ASSOCIATIONS, new ArrayList<Map<String, Object>>());
        orgTerm.put(Constants.IDENTIFIER, "orgTermId1");

        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, Arrays.asList(orgTerm));

        Map<String, Object> designationTerm = new HashMap<>();
        designationTerm.put(Constants.NAME, "Manager");
        designationTerm.put(Constants.IDENTIFIER, "desigTermId1");

        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, Arrays.asList(designationTerm));

        List<Map<String, Object>> categories = Arrays.asList(orgCategory, designationCategory);
        Map<String, Object> frameworkObject = new HashMap<>();
        frameworkObject.put(Constants.CATEGORIES, categories);
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.FRAMEWORK, frameworkObject);
        Map<String, Object> termFrameworkCompetencies = new HashMap<>();
        termFrameworkCompetencies.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(termFrameworkCompetencies);

        Map<String, Object> genericResponse = new HashMap<>();
        genericResponse.put(Constants.RESPONSE_CODE, "OK");
        genericResponse.put(Constants.RESULT, java.util.Collections.singletonMap("updated", "true"));
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(genericResponse);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(genericResponse);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        tempUploadFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        tempUploadFile.getParentFile().mkdirs();
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Designation");
            Row dataRow = sheet.createRow(1);
            dataRow.createCell(0).setCellValue("Manager");
            try (FileOutputStream fos = new FileOutputStream(tempUploadFile)) {
                workbook.write(fos);
            }
        }

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        verify(storageService).uploadFile(any(File.class), anyString(), anyString());
    }

    @Test
    void initiateBulkUpload_orgAssociationsNonEmpty_newDesignationAppendedAndPublished() throws Exception {
        String fileName = "org-associations-nonempty-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("[]");
        stubUserOrgMatch("org1", "spvChannel");

        Map<String, Object> existingOrgAssoc = new HashMap<>();
        existingOrgAssoc.put(Constants.NAME, "Director");
        existingOrgAssoc.put(Constants.IDENTIFIER, "existingDesigAssoc1");

        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.STATUS, Constants.LIVE);
        orgTerm.put(Constants.CODE, "orgCode1");
        orgTerm.put(Constants.ASSOCIATIONS, Arrays.asList(existingOrgAssoc));
        orgTerm.put(Constants.IDENTIFIER, "orgTermId1");

        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, Arrays.asList(orgTerm));

        Map<String, Object> designationTerm = new HashMap<>();
        designationTerm.put(Constants.NAME, "Manager");
        designationTerm.put(Constants.IDENTIFIER, "desigTermId1");

        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, Arrays.asList(designationTerm));

        List<Map<String, Object>> categories = Arrays.asList(orgCategory, designationCategory);
        Map<String, Object> frameworkObject = new HashMap<>();
        frameworkObject.put(Constants.CATEGORIES, categories);
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.FRAMEWORK, frameworkObject);
        Map<String, Object> termFrameworkCompetencies = new HashMap<>();
        termFrameworkCompetencies.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(termFrameworkCompetencies);

        Map<String, Object> genericResponse = new HashMap<>();
        genericResponse.put(Constants.RESPONSE_CODE, "OK");
        genericResponse.put(Constants.RESULT, java.util.Collections.singletonMap("updated", "true"));
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(genericResponse);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(genericResponse);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        tempUploadFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        tempUploadFile.getParentFile().mkdirs();
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Designation");
            Row dataRow = sheet.createRow(1);
            dataRow.createCell(0).setCellValue("Manager");
            try (FileOutputStream fos = new FileOutputStream(tempUploadFile)) {
                workbook.write(fos);
            }
        }

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        verify(storageService).uploadFile(any(File.class), anyString(), anyString());
    }

    @Test
    void initiateBulkUpload_associationPublishFails_marksAllRowsFailed() throws Exception {
        String fileName = "association-publish-fails-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("[]");
        stubUserOrgMatch("org1", "spvChannel");

        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.STATUS, Constants.LIVE);
        orgTerm.put(Constants.CODE, "orgCode1");
        orgTerm.put(Constants.ASSOCIATIONS, new ArrayList<Map<String, Object>>());
        orgTerm.put(Constants.IDENTIFIER, "orgTermId1");

        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, Arrays.asList(orgTerm));

        Map<String, Object> designationTerm = new HashMap<>();
        designationTerm.put(Constants.NAME, "Manager");
        designationTerm.put(Constants.IDENTIFIER, "desigTermId1");

        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, Arrays.asList(designationTerm));

        List<Map<String, Object>> categories = Arrays.asList(orgCategory, designationCategory);
        Map<String, Object> frameworkObject = new HashMap<>();
        frameworkObject.put(Constants.CATEGORIES, categories);
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.FRAMEWORK, frameworkObject);
        Map<String, Object> termFrameworkCompetencies = new HashMap<>();
        termFrameworkCompetencies.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(termFrameworkCompetencies);

        Map<String, Object> patchFailResponse = new HashMap<>();
        patchFailResponse.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(patchFailResponse);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        tempUploadFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        tempUploadFile.getParentFile().mkdirs();
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Designation");
            Row dataRow = sheet.createRow(1);
            dataRow.createCell(0).setCellValue("Manager");
            try (FileOutputStream fos = new FileOutputStream(tempUploadFile)) {
                workbook.write(fos);
            }
        }

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, org.mockito.Mockito.atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateBulkUpload_frameworkLookupThrowsHitsOuterCatch() throws Exception {
        String fileName = "framework-lookup-throws-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("[]");
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenThrow(new RuntimeException("km lookup failed"));

        tempUploadFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        tempUploadFile.getParentFile().mkdirs();
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Designation");
            Row dataRow = sheet.createRow(1);
            dataRow.createCell(0).setCellValue("Manager");
            try (FileOutputStream fos = new FileOutputStream(tempUploadFile)) {
                workbook.write(fos);
            }
        }

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        verify(cassandraOperation, org.mockito.Mockito.atLeastOnce()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    // ================= addAssociationAndPublish (reflection) =================

    @Test
    void addAssociationAndPublish_publishFails_addsError() throws Exception {
        Map<String, Object> updateSuccessResponse = new HashMap<>();
        updateSuccessResponse.put(Constants.RESPONSE_CODE, "OK");
        updateSuccessResponse.put(Constants.RESULT, java.util.Collections.singletonMap("updated", "true"));
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(updateSuccessResponse);

        Map<String, Object> publishFailResponse = new HashMap<>();
        publishFailResponse.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(publishFailResponse);

        Map<String, Object> assoc = new HashMap<>();
        assoc.put(Constants.IDENTIFIER, "assoc1");
        List<Map<String, Object>> associationList = new ArrayList<>(Arrays.asList(assoc));
        List<String> errList = new ArrayList<>();

        invokePrivate("addAssociationAndPublish",
                new Class<?>[]{String.class, List.class, List.class, String.class, String.class},
                "fwk1", associationList, errList, "org1", "orgCode1");

        assertTrue(errList.contains("Issue while publish the framework."));
    }

    @Test
    void addAssociationAndPublish_exceptionIsCaughtAndAddsError() throws Exception {
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any()))
                .thenThrow(new RuntimeException("patch failed"));

        Map<String, Object> assoc = new HashMap<>();
        assoc.put(Constants.IDENTIFIER, "assoc1");
        List<Map<String, Object>> associationList = new ArrayList<>(Arrays.asList(assoc));
        List<String> errList = new ArrayList<>();

        invokePrivate("addAssociationAndPublish",
                new Class<?>[]{String.class, List.class, List.class, String.class, String.class},
                "fwk1", associationList, errList, "org1", "orgCode1");

        assertTrue(errList.contains("Issue while publish or adding the associations to the framework."));
    }

    // ================= addUpdateDesignationMapping (reflection) =================

    @Test
    void addUpdateDesignationMapping_createsNewTerm_whenAssociationIdentifierEmpty() throws Exception {
        Map<String, Object> postResponse = new HashMap<>();
        postResponse.put(Constants.RESPONSE_CODE, "OK");
        Map<String, Object> result = new HashMap<>();
        result.put("node_id", new ArrayList<>(Arrays.asList("newNode1")));
        postResponse.put(Constants.RESULT, result);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(postResponse);

        Map<String, Object> designationMap = new HashMap<>();
        designationMap.put(Constants.DESIGNATION, "Manager");
        designationMap.put(Constants.DESCRIPTION, "desc1");
        designationMap.put(Constants.ID, "id-1");

        Map<String, Object> orgObject = new HashMap<>();
        orgObject.put(Constants.CODE, "orgCode1");

        Map<String, String> userObject = new HashMap<>();
        userObject.put(Constants.USER_ID, "user1");
        userObject.put(Constants.FIRSTNAME, "John");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.DESIGNATION, designationMap);
        infoMap.put(Constants.ORGANISATION, orgObject);
        infoMap.put(Constants.USER, userObject);

        List<String> invalidErrList = new ArrayList<>();
        List<String> associationsIdentifierList = new ArrayList<>();

        invokePrivate("addUpdateDesignationMapping",
                new Class<?>[]{String.class, Map.class, List.class, String.class, List.class},
                "fwk1", infoMap, invalidErrList, null, associationsIdentifierList);

        assertTrue(invalidErrList.isEmpty());
        assertTrue(associationsIdentifierList.contains("newNode1"));
    }

    @Test
    void addUpdateDesignationMapping_termCreationFails_doesNotAddAssociation() throws Exception {
        Map<String, Object> failResponse = new HashMap<>();
        failResponse.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(failResponse);

        Map<String, Object> designationMap = new HashMap<>();
        designationMap.put(Constants.DESIGNATION, "Manager");
        designationMap.put(Constants.DESCRIPTION, "desc1");
        designationMap.put(Constants.ID, "id-1");

        Map<String, Object> orgObject = new HashMap<>();
        orgObject.put(Constants.CODE, "orgCode1");

        Map<String, String> userObject = new HashMap<>();
        userObject.put(Constants.USER_ID, "user1");
        userObject.put(Constants.FIRSTNAME, "John");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.DESIGNATION, designationMap);
        infoMap.put(Constants.ORGANISATION, orgObject);
        infoMap.put(Constants.USER, userObject);

        List<String> invalidErrList = new ArrayList<>();
        List<String> associationsIdentifierList = new ArrayList<>();

        invokePrivate("addUpdateDesignationMapping",
                new Class<?>[]{String.class, Map.class, List.class, String.class, List.class},
                "fwk1", infoMap, invalidErrList, "", associationsIdentifierList);

        assertTrue(associationsIdentifierList.isEmpty());
    }

    @Test
    void addUpdateDesignationMapping_missingUserInfoThrowsAndIsCaught() throws Exception {
        Map<String, Object> designationMap = new HashMap<>();
        designationMap.put(Constants.DESIGNATION, "Manager");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.DESIGNATION, designationMap);
        // Intentionally omit Constants.ORGANISATION and Constants.USER to trigger an NPE
        // inside designationTermObject(), exercising addUpdateDesignationMapping's catch block.

        List<String> invalidErrList = new ArrayList<>();
        List<String> associationsIdentifierList = new ArrayList<>();

        invokePrivate("addUpdateDesignationMapping",
                new Class<?>[]{String.class, Map.class, List.class, String.class, List.class},
                "fwk1", infoMap, invalidErrList, null, associationsIdentifierList);

        assertTrue(invalidErrList.contains("Issue while creating the term object for designation."));
    }

    // ================= downloadFile: cleanup warning + unauthorized (empty userInfoMap) =================

    @Test
    void downloadFile_cleanupFailureLogsWarningAndReturnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("rootOrg1", "spvChannel");

        String fileName = "cleanup-fail-dir-" + System.nanoTime();
        java.nio.file.Path dirPath = java.nio.file.Paths.get(Constants.LOCAL_BASE_PATH, fileName);
        java.nio.file.Files.createDirectories(dirPath);
        java.nio.file.Path nestedFile = dirPath.resolve("nested.txt");
        java.nio.file.Files.write(nestedFile, "x".getBytes());

        try {
            ResponseEntity<org.springframework.core.io.Resource> response =
                    service.downloadFile(fileName, "rootOrg1", "token");
            assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        } finally {
            java.nio.file.Files.deleteIfExists(nestedFile);
            java.nio.file.Files.deleteIfExists(dirPath);
        }
    }

    @Test
    void downloadFile_userInfoMapEmptyReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        // userUtilityService.getUserDetailsFromDB is intentionally left unstubbed so the
        // userInfoMap stays empty, exercising validateUserOrgId's "return false" branch.

        ResponseEntity<org.springframework.core.io.Resource> response =
                service.downloadFile("report.xlsx", "rootOrg1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    // ================= setErrorDetails / uploadTheUpdatedFile / populateDataFromFrameworkTerm (reflection) =================

    @Test
    void setErrorDetails_appendsFailureMessageToCells() throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row row = sheet.createRow(0);
            org.apache.poi.ss.usermodel.Cell statusCell = row.createCell(1);
            org.apache.poi.ss.usermodel.Cell errorCell = row.createCell(2);

            StringBuffer buffer = new StringBuffer();
            List<String> errList = new ArrayList<>(Arrays.asList("Designation"));

            invokePrivate("setErrorDetails",
                    new Class<?>[]{StringBuffer.class, List.class, org.apache.poi.ss.usermodel.Cell.class, org.apache.poi.ss.usermodel.Cell.class},
                    buffer, errList, statusCell, errorCell);

            assertEquals(Constants.FAILED_UPPERCASE, statusCell.getStringCellValue());
            assertTrue(errorCell.getStringCellValue().contains("Designation"));
        }
    }

    @Test
    void uploadTheUpdatedFile_uploadFails_returnsFailedStatus() throws Exception {
        SBApiResponse failedUpload = new SBApiResponse();
        failedUpload.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failedUpload.getParams().setErrmsg("storage down");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(failedUpload);

        String fileName = "upload-fail-" + System.nanoTime() + ".xlsx";
        tempUploadFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        tempUploadFile.getParentFile().mkdirs();
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            workbook.createSheet("Sheet1");
            String result = (String) invokePrivate("uploadTheUpdatedFile",
                    new Class<?>[]{File.class, XSSFWorkbook.class}, tempUploadFile, workbook);
            assertEquals(Constants.FAILED_UPPERCASE, result);
        }
    }

    @Test
    void populateDataFromFrameworkTerm_emptyResponseReturnsNull() throws Exception {
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(new HashMap<>());

        Object result = invokePrivate("populateDataFromFrameworkTerm", new Class<?>[]{String.class}, "fwk1");

        assertEquals(null, result);
    }

    // ================= additional branch coverage =================

    @Test
    void getDesignationObject_emptyMasterList_returnsNull() throws Exception {
        Object result = invokePrivate("getDesignationObject",
                new Class<?>[]{List.class, String.class}, new ArrayList<Map<String, Object>>(), "Manager");

        assertEquals(null, result);
    }

    private Map<String, Object> buildFrameworkLookupResponse(Map<String, Object> orgCategory, Map<String, Object> designationCategory) {
        List<Map<String, Object>> categories = Arrays.asList(orgCategory, designationCategory);
        Map<String, Object> frameworkObject = new HashMap<>();
        frameworkObject.put(Constants.CATEGORIES, categories);
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.FRAMEWORK, frameworkObject);
        Map<String, Object> termFrameworkCompetencies = new HashMap<>();
        termFrameworkCompetencies.put(Constants.RESULT, resultMap);
        return termFrameworkCompetencies;
    }

    private File writeDesignationSheet(String fileName, String cellValue, boolean numericCell) throws Exception {
        File file = new File(Constants.LOCAL_BASE_PATH + fileName);
        file.getParentFile().mkdirs();
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Designation");
            if (cellValue != null) {
                Row dataRow = sheet.createRow(1);
                if (numericCell) {
                    dataRow.createCell(0).setCellValue(Double.parseDouble(cellValue));
                } else {
                    dataRow.createCell(0).setCellValue(cellValue);
                }
            }
            try (FileOutputStream fos = new FileOutputStream(file)) {
                workbook.write(fos);
            }
        }
        return file;
    }

    @Test
    void initiateBulkUpload_invalidDesignation_notInOrgOrMasterList_marksRowFailed() throws Exception {
        String fileName = "invalid-designation-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("[]");

        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, new ArrayList<Map<String, Object>>());

        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, new ArrayList<Map<String, Object>>());

        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(buildFrameworkLookupResponse(orgCategory, designationCategory));

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        tempUploadFile = writeDesignationSheet(fileName, "UnknownDesignation", false);

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, org.mockito.Mockito.atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateBulkUpload_nonStringDesignationCell_marksRowFailed() throws Exception {
        String fileName = "non-string-cell-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("[]");

        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, new ArrayList<Map<String, Object>>());

        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, new ArrayList<Map<String, Object>>());

        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(buildFrameworkLookupResponse(orgCategory, designationCategory));

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        tempUploadFile = writeDesignationSheet(fileName, "123", true);

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, org.mockito.Mockito.atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateBulkUpload_orgFrameworkTermNotLive_marksRowFailed() throws Exception {
        String fileName = "org-term-not-live-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA))
                .thenReturn("[{\"designation\":\"Manager\",\"id\":\"id-1\",\"description\":\"desc1\"}]");

        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.STATUS, "Draft");
        orgTerm.put(Constants.CODE, "orgCode1");
        orgTerm.put(Constants.ASSOCIATIONS, new ArrayList<Map<String, Object>>());
        orgTerm.put(Constants.IDENTIFIER, "orgTermId1");

        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, Arrays.asList(orgTerm));

        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, new ArrayList<Map<String, Object>>());

        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(buildFrameworkLookupResponse(orgCategory, designationCategory));

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        tempUploadFile = writeDesignationSheet(fileName, "Manager", false);

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, org.mockito.Mockito.atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateBulkUpload_designationMatchedButOrgFrameworkTermsEmpty_marksRowFailed() throws Exception {
        String fileName = "org-terms-empty-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("[]");

        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, new ArrayList<Map<String, Object>>());

        Map<String, Object> designationTerm = new HashMap<>();
        designationTerm.put(Constants.NAME, "Manager");
        designationTerm.put(Constants.IDENTIFIER, "desigTermId1");

        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, Arrays.asList(designationTerm));

        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(buildFrameworkLookupResponse(orgCategory, designationCategory));

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        tempUploadFile = writeDesignationSheet(fileName, "Manager", false);

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, org.mockito.Mockito.atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateBulkUpload_emptySheetWithNoDataRows_marksEmptyFileFailed() throws Exception {
        String fileName = "empty-sheet-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("[]");

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        tempUploadFile = writeDesignationSheet(fileName, null, false);

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, org.mockito.Mockito.atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    // ================= additional branch coverage: populateDataFromFrameworkTerm =================

    @Test
    void populateDataFromFrameworkTerm_resultEmptyReturnsNull() throws Exception {
        Map<String, Object> termFrameworkCompetencies = new HashMap<>();
        termFrameworkCompetencies.put(Constants.RESULT, new HashMap<>());
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(termFrameworkCompetencies);

        Object result = invokePrivate("populateDataFromFrameworkTerm", new Class<?>[]{String.class}, "fwk1");

        assertNull(result);
    }

    @Test
    void populateDataFromFrameworkTerm_frameworkObjectEmptyReturnsNull() throws Exception {
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.FRAMEWORK, new HashMap<>());
        Map<String, Object> termFrameworkCompetencies = new HashMap<>();
        termFrameworkCompetencies.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(termFrameworkCompetencies);

        Object result = invokePrivate("populateDataFromFrameworkTerm", new Class<?>[]{String.class}, "fwk1");

        assertNull(result);
    }

    // ================= additional branch coverage: term create/update/publish null-response paths =================

    @Test
    void addUpdateDesignationMapping_createTermResponseNull_doesNotAddAssociationOrError() throws Exception {
        // fetchResultUsingPost intentionally left unstubbed -> returns null, exercising
        // createFrameworkTerm's termResponse == null branch.
        Map<String, Object> designationMap = new HashMap<>();
        designationMap.put(Constants.DESIGNATION, "Manager");
        designationMap.put(Constants.DESCRIPTION, "desc1");
        designationMap.put(Constants.ID, "id-1");

        Map<String, Object> orgObject = new HashMap<>();
        orgObject.put(Constants.CODE, "orgCode1");

        Map<String, String> userObject = new HashMap<>();
        userObject.put(Constants.USER_ID, "user1");
        userObject.put(Constants.FIRSTNAME, "John");

        Map<String, Object> infoMap = new HashMap<>();
        infoMap.put(Constants.DESIGNATION, designationMap);
        infoMap.put(Constants.ORGANISATION, orgObject);
        infoMap.put(Constants.USER, userObject);

        List<String> invalidErrList = new ArrayList<>();
        List<String> associationsIdentifierList = new ArrayList<>();

        invokePrivate("addUpdateDesignationMapping",
                new Class<?>[]{String.class, Map.class, List.class, String.class, List.class},
                "fwk1", infoMap, invalidErrList, null, associationsIdentifierList);

        assertTrue(invalidErrList.isEmpty());
        assertTrue(associationsIdentifierList.isEmpty());
    }

    @Test
    void addAssociationAndPublish_updateResponseNull_addsAssociationError() throws Exception {
        // fetchResultUsingPatch intentionally left unstubbed -> returns null, exercising
        // updateFrameworkTerm's termResponse == null branch.
        Map<String, Object> assoc = new HashMap<>();
        assoc.put(Constants.IDENTIFIER, "assoc1");
        List<Map<String, Object>> associationList = new ArrayList<>(Arrays.asList(assoc));
        List<String> errList = new ArrayList<>();

        invokePrivate("addAssociationAndPublish",
                new Class<?>[]{String.class, List.class, List.class, String.class, String.class},
                "fwk1", associationList, errList, "org1", "orgCode1");

        assertTrue(errList.contains("Issue while adding the associations to the framework for theme."));
    }

    @Test
    void addAssociationAndPublish_publishResponseNull_addsPublishError() throws Exception {
        Map<String, Object> updateSuccessResponse = new HashMap<>();
        updateSuccessResponse.put(Constants.RESPONSE_CODE, "OK");
        updateSuccessResponse.put(Constants.RESULT, java.util.Collections.singletonMap("updated", "true"));
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(updateSuccessResponse);
        // fetchResultUsingPost intentionally left unstubbed -> returns null, exercising
        // publishFramework's termResponse == null branch.

        Map<String, Object> assoc = new HashMap<>();
        assoc.put(Constants.IDENTIFIER, "assoc1");
        List<Map<String, Object>> associationList = new ArrayList<>(Arrays.asList(assoc));
        List<String> errList = new ArrayList<>();

        invokePrivate("addAssociationAndPublish",
                new Class<?>[]{String.class, List.class, List.class, String.class, String.class},
                "fwk1", associationList, errList, "org1", "orgCode1");

        assertTrue(errList.contains("Issue while publish the framework."));
    }

    // ================= additional branch coverage: validateUserOrgId mixed branch / null records list =================

    @Test
    void getBulkUploadDetails_channelMismatchButOrgIdMatches_returnsOk() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("rootOrg1", "notSpvChannel");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void getBulkUploadDetails_nullRecordsList_countIsZero() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("rootOrg1", "spvChannel");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList())).thenReturn(null);

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "rootOrg1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(0, response.getResult().get(Constants.COUNT));
    }

    // ================= additional branch coverage: updateOrgCompetencyDesignationMappingBulkUploadStatus optional fields =================

    @Test
    void updateOrgCompetencyDesignationMappingBulkUploadStatus_emptyStatusAndNegativeCounts_skipsOptionalFields() {
        assertDoesNotThrow(() -> service.updateOrgCompetencyDesignationMappingBulkUploadStatus(
                "org1", "id1", "", -1, -1, -1));

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<?, ?> captured = captor.getValue();
        assertFalse(captured.containsKey(Constants.STATUS));
        assertFalse(captured.containsKey(Constants.TOTAL_RECORDS));
        assertFalse(captured.containsKey(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertFalse(captured.containsKey(Constants.FAILED_RECORDS_COUNT));
    }

    // ================= additional branch coverage: getOrgAddedDesignation / getDesignationObject =================

    @Test
    void getOrgAddedDesignation_noDesignationCategory_returnsEmptyList() throws Exception {
        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, new ArrayList<Map<String, Object>>());

        Object result = invokePrivate("getOrgAddedDesignation", new Class<?>[]{List.class},
                new ArrayList<>(Arrays.asList(orgCategory)));

        assertTrue(((List<?>) result).isEmpty());
    }

    @Test
    void getOrgAddedDesignation_categoryPresentButTermsEmpty_returnsEmptyList() throws Exception {
        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, new ArrayList<Map<String, Object>>());

        Object result = invokePrivate("getOrgAddedDesignation", new Class<?>[]{List.class},
                new ArrayList<>(Arrays.asList(designationCategory)));

        assertTrue(((List<?>) result).isEmpty());
    }

    @Test
    void getDesignationObject_noDesignationCategory_returnsNull() throws Exception {
        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, new ArrayList<Map<String, Object>>());

        Object result = invokePrivate("getDesignationObject",
                new Class<?>[]{List.class, String.class}, new ArrayList<>(Arrays.asList(orgCategory)), "Manager");

        assertNull(result);
    }

    @Test
    void getDesignationObject_categoryPresentButTermsEmpty_returnsNull() throws Exception {
        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, new ArrayList<Map<String, Object>>());

        Object result = invokePrivate("getDesignationObject",
                new Class<?>[]{List.class, String.class}, new ArrayList<>(Arrays.asList(designationCategory)), "Manager");

        assertNull(result);
    }

    // ================= additional branch coverage: designation already mapped to org / org term not live =================

    @Test
    void initiateBulkUpload_designationAlreadyMappedToOrg_marksInvalid() throws Exception {
        String fileName = "designation-already-mapped-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("[]");
        stubUserOrgMatch("org1", "spvChannel");

        Map<String, Object> existingOrgAssoc = new HashMap<>();
        existingOrgAssoc.put(Constants.NAME, "Manager");
        existingOrgAssoc.put(Constants.IDENTIFIER, "existingDesigAssoc1");

        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.STATUS, Constants.LIVE);
        orgTerm.put(Constants.CODE, "orgCode1");
        orgTerm.put(Constants.ASSOCIATIONS, Arrays.asList(existingOrgAssoc));
        orgTerm.put(Constants.IDENTIFIER, "orgTermId1");

        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, Arrays.asList(orgTerm));

        Map<String, Object> designationTerm = new HashMap<>();
        designationTerm.put(Constants.NAME, "Manager");
        designationTerm.put(Constants.IDENTIFIER, "desigTermId1");

        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, Arrays.asList(designationTerm));

        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(buildFrameworkLookupResponse(orgCategory, designationCategory));

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        tempUploadFile = writeDesignationSheet(fileName, "Manager", false);

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, org.mockito.Mockito.atLeastOnce()).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        boolean sawFailed = captor.getAllValues().stream()
                .anyMatch(m -> Constants.FAILED_UPPERCASE.equalsIgnoreCase((String) m.get(Constants.STATUS)));
        assertTrue(sawFailed);
    }

    @Test
    void initiateBulkUpload_designationPresentButOrgTermNotLive_noLiveTermErrorDuringAssociationUpdate() throws Exception {
        String fileName = "org-term-not-live-with-association-" + System.nanoTime() + ".xlsx";
        Map<String, String> inputDataMap = buildValidKafkaInputMap(fileName);
        String value = new ObjectMapper().writeValueAsString(inputDataMap);

        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA)).thenReturn("[]");
        stubUserOrgMatch("org1", "spvChannel");

        Map<String, Object> orgTerm = new HashMap<>();
        orgTerm.put(Constants.STATUS, "Draft");
        orgTerm.put(Constants.CODE, "orgCode1");
        orgTerm.put(Constants.ASSOCIATIONS, new ArrayList<Map<String, Object>>());
        orgTerm.put(Constants.IDENTIFIER, "orgTermId1");

        Map<String, Object> orgCategory = new HashMap<>();
        orgCategory.put("code", Constants.ORG);
        orgCategory.put(Constants.TERMS, Arrays.asList(orgTerm));

        Map<String, Object> designationTerm = new HashMap<>();
        designationTerm.put(Constants.NAME, "Manager");
        designationTerm.put(Constants.IDENTIFIER, "desigTermId1");

        Map<String, Object> designationCategory = new HashMap<>();
        designationCategory.put("code", Constants.DESIGNATION);
        designationCategory.put(Constants.TERMS, Arrays.asList(designationTerm));

        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenReturn(buildFrameworkLookupResponse(orgCategory, designationCategory));

        Map<String, Object> genericResponse = new HashMap<>();
        genericResponse.put(Constants.RESPONSE_CODE, "OK");
        genericResponse.put(Constants.RESULT, java.util.Collections.singletonMap("updated", "true"));
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(genericResponse);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(genericResponse);

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        tempUploadFile = writeDesignationSheet(fileName, "Manager", false);

        assertDoesNotThrow(() -> service.initiateOrgDesignationBulkUploadProcess(value));

        verify(storageService).uploadFile(any(File.class), anyString(), anyString());
    }

    // ================= additional branch coverage: downloadFile cleanup delete failure =================

    @Test
    void downloadFile_cleanupDeleteFails_logsWarningButStillReturnsResponse() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        stubUserOrgMatch("rootOrg1", "spvChannel");

        String fileName = "delete-fail-" + System.nanoTime() + ".xlsx";
        tempUploadFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        tempUploadFile.getParentFile().mkdirs();
        try (FileOutputStream fos = new FileOutputStream(tempUploadFile)) {
            fos.write("sample content".getBytes());
        }

        try (java.io.FileInputStream lock = new java.io.FileInputStream(tempUploadFile)) {
            ResponseEntity<org.springframework.core.io.Resource> response =
                    service.downloadFile(fileName, "rootOrg1", "token");

            assertEquals(HttpStatus.OK, response.getStatusCode());
        }
    }
}
