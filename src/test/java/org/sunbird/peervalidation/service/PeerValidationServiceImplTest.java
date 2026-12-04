package org.sunbird.peervalidation.service;

import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.action.search.SearchResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.common.util.ProjectUtil;
import org.sunbird.core.producer.Producer;
import org.sunbird.storage.service.StorageServiceImpl;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PeerValidationServiceImplTest {

    @Mock
    private CassandraOperation cassandraOperation;

    @Mock
    private Producer kafkaProducer;

    @Mock
    private AccessTokenValidator accessTokenValidator;

    @Mock
    private CbExtServerProperties serverProperties;

    @Mock
    private IndexerService indexerService;

    @Mock
    private StorageServiceImpl storageServiceImpl;

    private PeerValidationServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new PeerValidationServiceImpl(cassandraOperation, kafkaProducer, accessTokenValidator,
                serverProperties, indexerService, storageServiceImpl);

        when(serverProperties.getFormMetaDataIndex()).thenReturn("form-meta-index");
        when(serverProperties.getPeerValidationReportTtlSeconds()).thenReturn(600);
        when(serverProperties.getReportDownloadRequestsTopic()).thenReturn("report-download-topic");
        when(serverProperties.getPeerValidationReportRestrictionHours()).thenReturn(24);
        when(serverProperties.getPeerValidationReportInprogressRestrictionHours()).thenReturn(2);
    }


    private void mockUserAndRole(String role) {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(userRecord));
        when(storageServiceImpl.getUserRoles(anyString(), anyString())).thenReturn(Collections.singletonList(role));
    }

    private SearchResponse formFoundResponse(String formTitle, String orgName) {
        SearchHit hit = mock(SearchHit.class);
        Map<String, Object> source = new HashMap<>();
        source.put(Constants.TITLE, formTitle);
        Map<String, Object> additionalProps = new HashMap<>();
        additionalProps.put(Constants.THUMBNAIL_LOWER, "thumb.png");
        source.put(Constants.ADDITIONAL_PROPERTIES, additionalProps);
        Map<String, Object> createdForEntry = new HashMap<>();
        createdForEntry.put(Constants.ORG_NAME, orgName);
        source.put(Constants.CREATED_FOR, Collections.singletonList(createdForEntry));
        when(hit.getSourceAsMap()).thenReturn(source);

        SearchHits hits = mock(SearchHits.class);
        when(hits.getTotalHits()).thenReturn(1L);
        when(hits.getHits()).thenReturn(new SearchHit[]{hit});

        SearchResponse response = mock(SearchResponse.class);
        when(response.getHits()).thenReturn(hits);
        return response;
    }

    private SearchResponse noHitsResponse() {
        SearchHits hits = mock(SearchHits.class);
        when(hits.getTotalHits()).thenReturn(0L);
        SearchResponse response = mock(SearchResponse.class);
        when(response.getHits()).thenReturn(hits);
        return response;
    }

    // ---------- initReportDownload ----------

    @Test
    void initReportDownload_blankFormId_returnsBadRequest() {
        SBApiResponse response = service.initReportDownload("", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ERR_MSG_FORM_ID_REQUIRED, response.getParams().getErrmsg());
    }

    @Test
    void initReportDownload_blankAuthToken_returnsBadRequest() {
        SBApiResponse response = service.initReportDownload("form1", "");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ERR_MSG_AUTH_TOKEN_REQUIRED, response.getParams().getErrmsg());
    }

    @Test
    void initReportDownload_invalidToken_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ERR_MSG_INVALID_TOKEN, response.getParams().getErrmsg());
    }

    @Test
    void initReportDownload_rootOrgNotFound_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains(Constants.ERR_MSG_FETCH_ROOT_ORG_FAILED));
    }

    @Test
    void initReportDownload_userLacksRole_returnsForbidden() {
        mockUserAndRole("SOME_OTHER_ROLE");

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void initReportDownload_existingReportWithin24Hours_returnsConflict() {
        mockUserAndRole(Constants.MDO_ADMIN);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.REPORT_STATUS_COMPLETED);
        existingRecord.put(Constants.DATE_CREATED_ON, new Date());
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(existingRecord));

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.CONFLICT, response.getResponseCode());
    }

    @Test
    void initReportDownload_formNotFound_returnsBadRequest() throws Exception {
        mockUserAndRole(Constants.MDO_LEADER);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        SearchResponse esResponse = noHitsResponse();
        when(indexerService.getEsResult(anyString(), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenReturn(esResponse);

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ERR_MSG_FORM_NOT_FOUND, response.getParams().getErrmsg());
    }

    @Test
    void initReportDownload_insertFails_returnsInternalServerError() throws Exception {
        mockUserAndRole(Constants.MDO_ADMIN);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        SearchResponse esResponse = formFoundResponse("Form Title", "Org Name");
        when(indexerService.getEsResult(anyString(), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenReturn(esResponse);

        SBApiResponse insertResp = new SBApiResponse();
        insertResp.getResult().put("response", "FAILED");
        when(cassandraOperation.insertRecordWithTTL(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyInt()))
                .thenReturn(insertResp);

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void initReportDownload_success_publishesKafkaMessage() throws Exception {
        mockUserAndRole(Constants.SPV_ADMIN);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        SearchResponse esResponse = formFoundResponse("Form Title", "Org Name");
        when(indexerService.getEsResult(anyString(), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenReturn(esResponse);

        SBApiResponse insertResp = new SBApiResponse();
        insertResp.getResult().put("response", Constants.SUCCESS);
        when(cassandraOperation.insertRecordWithTTL(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyInt()))
                .thenReturn(insertResp);

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(kafkaProducer).push(eq("report-download-topic"), anyMap());
    }

    @Test
    void initReportDownload_exceptionDuringProcessing_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void initReportDownload_fetchRootOrgThrowsException_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db error"));

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains(Constants.ERR_MSG_FETCH_ROOT_ORG_FAILED));
    }

    @Test
    void initReportDownload_existingReportInProgress_returnsConflict() {
        mockUserAndRole(Constants.MDO_ADMIN);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.STATUS, Constants.REPORT_STATUS_IN_PROGRESS);
        existingRecord.put(Constants.DATE_CREATED_ON, new Date());
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(existingRecord));

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.CONFLICT, response.getResponseCode());
    }

    @Test
    void initReportDownload_existingReportCheckThrows_continuesProcessing() throws Exception {
        mockUserAndRole(Constants.MDO_ADMIN);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db down"));
        SearchResponse esResponse = formFoundResponse("Form Title", "Org Name");
        when(indexerService.getEsResult(anyString(), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenReturn(esResponse);

        SBApiResponse insertResp = new SBApiResponse();
        insertResp.getResult().put("response", Constants.SUCCESS);
        when(cassandraOperation.insertRecordWithTTL(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyInt()))
                .thenReturn(insertResp);

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void initReportDownload_existingReportsNullCreatedOnAndOldCompleted_continuesProcessing() throws Exception {
        mockUserAndRole(Constants.MDO_ADMIN);

        Map<String, Object> nullCreatedOnRecord = new HashMap<>();
        nullCreatedOnRecord.put(Constants.STATUS, Constants.REPORT_STATUS_COMPLETED);

        Map<String, Object> oldCompletedRecord = new HashMap<>();
        oldCompletedRecord.put(Constants.STATUS, Constants.REPORT_STATUS_COMPLETED);
        oldCompletedRecord.put(Constants.DATE_CREATED_ON, new Date(System.currentTimeMillis() - (48L * 60 * 60 * 1000)));

        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyList()))
                .thenReturn(java.util.Arrays.asList(nullCreatedOnRecord, oldCompletedRecord));

        SearchResponse esResponse = noHitsResponse();
        when(indexerService.getEsResult(anyString(), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenReturn(esResponse);

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ERR_MSG_FORM_NOT_FOUND, response.getParams().getErrmsg());
    }

    @Test
    void initReportDownload_getFormDataThrowsException_returnsFormNotFound() throws Exception {
        mockUserAndRole(Constants.MDO_ADMIN);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        when(indexerService.getEsResult(anyString(), anyString(), any(), eq(ProjectUtil.ESIndexType.IGOT_ES)))
                .thenThrow(new RuntimeException("es down"));

        SBApiResponse response = service.initReportDownload("form1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ERR_MSG_FORM_NOT_FOUND, response.getParams().getErrmsg());
    }

    // ---------- listReportDownloads ----------

    @Test
    void listReportDownloads_blankAuthToken_returnsBadRequest() {
        SBApiResponse response = service.listReportDownloads("");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void listReportDownloads_invalidToken_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.listReportDownloads("token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void listReportDownloads_rootOrgNotFound_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.listReportDownloads("token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void listReportDownloads_success_returnsRecords() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(userRecord));

        List<Map<String, Object>> reportRecords = new ArrayList<>();
        reportRecords.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyList()))
                .thenReturn(reportRecords);

        SBApiResponse response = service.listReportDownloads("token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        assertNotNull(response.get(Constants.RESPONSE));
    }

    @Test
    void listReportDownloads_nullRecords_returnsEmptyList() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(userRecord));
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER_SURVEY_REPORT), anyMap(), anyList()))
                .thenReturn(null);

        SBApiResponse response = service.listReportDownloads("token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(new ArrayList<>(), response.get(Constants.RESPONSE));
    }

    @Test
    void listReportDownloads_exceptionDuringProcessing_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.listReportDownloads("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }
}
