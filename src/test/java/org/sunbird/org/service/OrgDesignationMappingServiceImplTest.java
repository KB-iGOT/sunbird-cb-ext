package org.sunbird.org.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.AfterEach;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new OrgDesignationMappingServiceImpl();
        setField("outboundRequestHandler", outboundRequestHandler);
        setField("serverProperties", serverProperties);
        setField("storageService", storageService);
        setField("kafkaProducer", kafkaProducer);
        setField("cassandraOperation", cassandraOperation);
        setField("objectMapper", new ObjectMapper());
        setField("accessTokenValidator", accessTokenValidator);
        setField("userUtilityService", userUtilityService);
        setField("redisCache", redisCache);
        setField("indexerService", indexerService);
        setField("esClient", esClient);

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

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = OrgDesignationMappingServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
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
    void getSampleFile_success() throws Exception {
        when(redisCache.getCache(Constants.DESIGNATION_MASTER_DATA))
                .thenReturn("[{\"designation\":\"Manager\"}]");

        ResponseEntity<?> response = service.getSampleFileForOrgDesignationMapping("org1", "token", "fwk1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void getSampleFile_emptyMasterDataReturnsInternalServerError() throws Exception {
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
}
