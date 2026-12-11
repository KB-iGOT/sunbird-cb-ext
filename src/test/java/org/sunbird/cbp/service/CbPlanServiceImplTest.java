package org.sunbird.cbp.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.cbp.model.dto.CbPlanDto;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SunbirdApiRequest;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.user.service.UserUtilityService;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class CbPlanServiceImplTest {

    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private UserUtilityService userUtilityService;
    @Mock private ContentService contentService;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private Producer kafkaProducer;
    @Mock private CbExtServerProperties cbExtServerProperties;

    private CbPlanServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new CbPlanServiceImpl(
                accessTokenValidator,
                cassandraOperation,
                userUtilityService,
                contentService,
                serverProperties,
                new ObjectMapper(),
                kafkaProducer,
                cbExtServerProperties);

        when(serverProperties.getCbPlanUpdatePublishAuthorizedRoles())
                .thenReturn(Collections.singletonList("ORG_ADMIN"));
    }

    // -------------------- helpers --------------------

    private SunbirdApiRequest request(Object body) {
        SunbirdApiRequest req = new SunbirdApiRequest();
        req.setRequest(body);
        return req;
    }

    private Map<String, Object> validCbPlanDtoMap() {
        Map<String, Object> map = new HashMap<>();
        map.put(Constants.NAME, "Plan1");
        map.put(Constants.CB_CONTENT_TYPE, "course");
        map.put(Constants.CB_CONTENT_LIST, Arrays.asList("c1", "c2"));
        map.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_ALL_USERS_TYPE);
        map.put(Constants.CB_ASSIGNMENT_TYPE_INFO, new ArrayList<String>());
        map.put(Constants.END_DATE, "2099-12-31");
        map.put(Constants.IS_APAR, Boolean.FALSE);
        return map;
    }

    private SBApiResponse sbSuccess() {
        SBApiResponse resp = new SBApiResponse();
        resp.put(Constants.RESPONSE, Constants.SUCCESS);
        return resp;
    }

    private SBApiResponse sbFailure() {
        SBApiResponse resp = new SBApiResponse();
        resp.put(Constants.RESPONSE, "FAILED");
        resp.getParams().setErrmsg("insert failed");
        return resp;
    }

    private Map<String, Object> mapSuccess() {
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE, Constants.SUCCESS);
        return resp;
    }

    private Map<String, Object> mapFailure() {
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE, "FAILED");
        resp.put(Constants.ERROR_MESSAGE, "update failed");
        return resp;
    }

    // ================= createCbPlan =================

    @Test
    void createCbPlan_blankUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.createCbPlan(request(validCbPlanDtoMap()), "org1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void createCbPlan_validationFailure_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> invalid = new HashMap<>();
        invalid.put(Constants.NAME, "");

        SBApiResponse response = service.createCbPlan(request(invalid), "org1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void createCbPlan_insertSuccess_returnsCreated() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(sbSuccess());

        SBApiResponse response = service.createCbPlan(request(validCbPlanDtoMap()), "org1", "token");

        assertEquals(Constants.CREATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void createCbPlan_insertFailure_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(sbFailure());

        SBApiResponse response = service.createCbPlan(request(validCbPlanDtoMap()), "org1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void createCbPlan_unexpectedException_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.createCbPlan(request(validCbPlanDtoMap()), "org1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= updateCbPlan =================

    @Test
    void updateCbPlan_blankUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.updateCbPlan(request(new HashMap<>()), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateCbPlan_missingId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.updateCbPlan(request(new HashMap<>()), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void updateCbPlan_planNotFound_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.updateCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateCbPlan_notAuthorized_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "someoneElse");
        existing.put(Constants.STATUS, Constants.DRAFT);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.updateCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Not Authorized to update cbp Plan", response.getParams().getErrmsg());
    }

    @Test
    void updateCbPlan_draftStatus_updateSuccess() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.DRAFT);
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(validCbPlanDtoMap()));
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());
        req.put(Constants.NAME, "Updated Name");

        SBApiResponse response = service.updateCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void updateCbPlan_liveWithDisallowedField_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.LIVE);
        existing.put(Constants.CB_PUBLISHED_BY, "user1");
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());
        req.put(Constants.CB_CONTENT_LIST, Arrays.asList("c1"));

        SBApiResponse response = service.updateCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateCbPlan_liveRemoveAparFlag_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.LIVE);
        existing.put(Constants.CB_PUBLISHED_BY, "user1");
        existing.put(Constants.IS_APAR, Boolean.TRUE);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());
        req.put(Constants.IS_APAR, Boolean.FALSE);

        SBApiResponse response = service.updateCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Cannot remove APAR flag for Live training plan.", response.getParams().getErrmsg());
    }

    @Test
    void updateCbPlan_updateFails_returnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.DRAFT);
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(validCbPlanDtoMap()));
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapFailure());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.updateCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void updateCbPlan_exception_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, "not-a-uuid");

        SBApiResponse response = service.updateCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ================= publishCbPlan =================

    @Test
    void publishCbPlan_blankUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlan_planNotFound_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlan_notAuthorized_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "someoneElse");
        existing.put(Constants.STATUS, Constants.DRAFT);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlan_alreadyPublished_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.LIVE);
        existing.put(Constants.DRAFT_DATA, null);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlan_alreadyRetired_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.CB_RETIRE);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().startsWith("CbPlan is already retired"));
    }

    @Test
    void publishCbPlan_draftStatus_publishSuccess() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.DRAFT);
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(validCbPlanDtoMap()));
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(sbSuccess());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());
        req.put(Constants.COMMENT, "publishing");

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void publishCbPlan_liveRepublish_updatesFieldsAndParsesEndDate() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.LIVE);
        existing.put(Constants.NAME, "OldName");
        existing.put(Constants.CB_ASSIGNMENT_TYPE_INFO, new ArrayList<String>());
        existing.put(Constants.END_DATE, new Date());
        Map<String, Object> draftMap = new HashMap<>();
        draftMap.put(Constants.NAME, "NewName");
        draftMap.put(Constants.END_DATE, "2099-01-01");
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(draftMap));
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(sbSuccess());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void publishCbPlan_updateFails_returnsBadRequest() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.DRAFT);
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(validCbPlanDtoMap()));
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapFailure());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlan_exception_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, "bad-uuid");

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ================= retireCbPlan =================

    @Test
    void retireCbPlan_blankUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.retireCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void retireCbPlan_planNotFound_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.retireCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void retireCbPlan_notAuthorized_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "someoneElse");
        existing.put(Constants.STATUS, Constants.LIVE);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.retireCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void retireCbPlan_alreadyRetired_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.CB_RETIRE);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.retireCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void retireCbPlan_success_updatesLookup() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.LIVE);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());

        List<Map<String, Object>> lookupRecords = new ArrayList<>();
        Map<String, Object> lookupRecord = new HashMap<>();
        lookupRecord.put(Constants.CB_ASSIGNMENT_TYPE_INFO_KEY, "AllUser");
        lookupRecords.add(lookupRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(lookupRecords);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());
        req.put(Constants.COMMENT, "archiving");

        SBApiResponse response = service.retireCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void retireCbPlan_updateFails_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.LIVE);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapFailure());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.retireCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void retireCbPlan_exception_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, "bad-uuid");

        SBApiResponse response = service.retireCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ================= readCbPlan =================

    @Test
    void readCbPlan_invalidId_returnsInternalServerError() {
        SBApiResponse response = service.readCbPlan("not-a-uuid", "org1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readCbPlan_planNotFound_returnsBadRequest() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.readCbPlan(UUID.randomUUID().toString(), "org1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void readCbPlan_liveNonCustomType_success() {
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.STATUS, Constants.LIVE);
        existing.put(Constants.DRAFT_DATA, null);
        existing.put(Constants.NAME, "Plan1");
        existing.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_ALL_USERS_TYPE);
        existing.put(Constants.CB_CONTENT_TYPE, "course");
        existing.put(Constants.CB_CONTENT_LIST, Collections.singletonList("c1"));
        existing.put(Constants.END_DATE, new Date());
        existing.put(Constants.CREATED_BY, "user1");
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);

        Map<String, String> userInfo = new HashMap<>();
        userInfo.put(Constants.FIRSTNAME, "John");
        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            out.put("user1", userInfo);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        Map<String, Object> contentMap = new HashMap<>();
        contentMap.put(Constants.STATUS, Constants.LIVE);
        contentMap.put(Constants.NAME, "Course1");
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(contentMap);

        SBApiResponse response = service.readCbPlan(UUID.randomUUID().toString(), "org1", "token");

        assertNotNull(response.getResult().get(Constants.CONTENT));
    }

    // ================= getCBPlanListForUser =================

    @Test
    void getCBPlanListForUser_twoArg_delegatesToPublicFlow() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("");

        SBApiResponse response = service.getCBPlanListForUser("org1", "token");

        assertNotNull(response);
    }

    @Test
    void getCBPlanListForUser_blankUserId_returnsResponseUnchanged() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("");

        SBApiResponse response = service.getCBPlanListForUser("org1", "token", false);

        assertNotNull(response);
    }

    @Test
    void getCBPlanListForUser_noUserFound_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getCBPlanListForUser("org1", "token", false);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void getCBPlanListForUser_noCbPlan_returnsOk() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");
        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, null);
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getCBPlanListForUser("org1", "user1", true);

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void getCBPlanListForUser_withActiveAparAndNonAparPlans_dedupsContent() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");
        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, null);
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);

        Map<String, Object> aparPlan = new HashMap<>();
        aparPlan.put(Constants.CB_IS_ACTIVE, true);
        aparPlan.put(Constants.IS_APAR, true);
        aparPlan.put(Constants.CB_CONTENT_LIST, Collections.singletonList("c1"));
        aparPlan.put(Constants.END_DATE, new Date());

        Map<String, Object> nonAparPlan = new HashMap<>();
        nonAparPlan.put(Constants.CB_IS_ACTIVE, true);
        nonAparPlan.put(Constants.IS_APAR, false);
        nonAparPlan.put(Constants.CB_CONTENT_LIST, Arrays.asList("c1", "c2"));
        nonAparPlan.put(Constants.END_DATE, new Date());

        List<Map<String, Object>> lookupResult = new ArrayList<>();
        lookupResult.add(aparPlan);
        lookupResult.add(nonAparPlan);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyList()))
                .thenReturn(lookupResult);

        Map<String, Object> contentC1 = new HashMap<>();
        contentC1.put(Constants.NAME, "Course1");
        Map<String, Object> contentC2 = new HashMap<>();
        contentC2.put(Constants.NAME, "Course2");
        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c1"), any())).thenReturn(contentC1);
        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c2"), any())).thenReturn(contentC2);

        SBApiResponse response = service.getCBPlanListForUser("org1", "user1", true);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.CONTENT));
    }

    // ================= requestCbplanContent =================

    @Test
    void requestCbplanContent_invalidPayload_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        Map<String, Object> req = new HashMap<>();

        SBApiResponse response = service.requestCbplanContent(request(req), "token", "org1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void requestCbplanContent_success_pushesToKafka() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.COMPETENCY, Collections.singletonMap("k", "v"));
        req.put("providerList", Collections.singletonList("org2"));
        req.put(Constants.DESCRIPTION, "desc");

        Map<String, String> mdoInfo = new HashMap<>();
        mdoInfo.put(Constants.ROOT_ORG_ID, "org1");
        mdoInfo.put(Constants.CHANNEL, "channel1");
        mdoInfo.put(Constants.EMAIL, "a@b.com");
        Map<String, Map<String, String>> mdoResult = new HashMap<>();
        mdoResult.put("user1", mdoInfo);
        when(userUtilityService.getUserDetails(anyList(), anyList())).thenReturn(mdoResult);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(sbSuccess());
        when(cbExtServerProperties.getCbplanContentRequestKafkaTopic()).thenReturn("topic1");

        SBApiResponse response = service.requestCbplanContent(request(req), "token", "org1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void requestCbplanContent_insertFails_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.COMPETENCY, Collections.singletonMap("k", "v"));
        req.put("providerList", Collections.singletonList("org2"));
        req.put(Constants.DESCRIPTION, "desc");

        Map<String, String> mdoInfo = new HashMap<>();
        mdoInfo.put(Constants.ROOT_ORG_ID, "org1");
        Map<String, Map<String, String>> mdoResult = new HashMap<>();
        mdoResult.put("user1", mdoInfo);
        when(userUtilityService.getUserDetails(anyList(), anyList())).thenReturn(mdoResult);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(sbFailure());

        SBApiResponse response = service.requestCbplanContent(request(req), "token", "org1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ================= listCbPlan =================

    @Test
    void listCbPlan_blankOrgId_returnsBadRequest() {
        SBApiResponse response = service.listCbPlan(request(new HashMap<>()), "", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void listCbPlan_nullRequest_returnsBadRequest() {
        SBApiResponse response = service.listCbPlan(request(null), "org1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void listCbPlan_missingFilters_returnsBadRequest() {
        SBApiResponse response = service.listCbPlan(request(new HashMap<>()), "org1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void listCbPlan_missingStatusFilter_returnsBadRequest() {
        Map<String, Object> searchBody = new HashMap<>();
        searchBody.put(Constants.FILTERS, new HashMap<>());

        SBApiResponse response = service.listCbPlan(request(searchBody), "org1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void listCbPlan_emptyResult_returnsZeroCount() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.STATUS, Constants.LIVE);
        Map<String, Object> searchBody = new HashMap<>();
        searchBody.put(Constants.FILTERS, filters);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.listCbPlan(request(searchBody), "org1", "token");

        assertEquals(0, response.getResult().get(Constants.COUNT));
    }

    @Test
    void listCbPlan_withRecords_filtersAndEnriches() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.STATUS, Constants.LIVE);
        Map<String, Object> searchBody = new HashMap<>();
        searchBody.put(Constants.FILTERS, filters);

        Map<String, Object> liveCustom = new HashMap<>();
        liveCustom.put(Constants.STATUS, Constants.LIVE);
        liveCustom.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_CUSTOM_TYPE);
        liveCustom.put(Constants.CB_ASSIGNMENT_TYPE_INFO, Collections.singletonList("user1"));
        liveCustom.put(Constants.CB_CONTENT_LIST, Collections.singletonList("c1"));
        liveCustom.put(Constants.CREATED_BY, "user1");
        liveCustom.put(Constants.UPDATED_AT, new Date());

        Map<String, Object> retired = new HashMap<>();
        retired.put(Constants.STATUS, Constants.CB_RETIRE);

        Map<String, Object> blankStatus = new HashMap<>();

        List<Map<String, Object>> cbPlanList = new ArrayList<>();
        cbPlanList.add(liveCustom);
        cbPlanList.add(retired);
        cbPlanList.add(blankStatus);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(cbPlanList);

        Map<String, Object> courseInfo = new HashMap<>();
        courseInfo.put(Constants.STATUS, Constants.LIVE);
        when(contentService.readContentFromCache(anyString(), anyList())).thenReturn(courseInfo);

        Map<String, String> userInfo = new HashMap<>();
        userInfo.put(Constants.FIRSTNAME, "John");
        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            List<String> ids = invocation.getArgument(0);
            for (String id : ids) {
                out.put(id, userInfo);
            }
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse response = service.listCbPlan(request(searchBody), "org1", "token");

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void listCbPlan_exception_returnsInternalServerError() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.STATUS, Constants.LIVE);
        Map<String, Object> searchBody = new HashMap<>();
        searchBody.put(Constants.FILTERS, filters);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.listCbPlan(request(searchBody), "org1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ================= updateCbPlan (additional branches) =================

    @Test
    void updateCbPlan_draftStatusNoExistingDraftData_withIsAparKey_updatesDraftInfo() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.DRAFT);
        existing.put(Constants.NAME, "OldName");
        existing.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_ALL_USERS_TYPE);
        existing.put(Constants.CB_ASSIGNMENT_TYPE_INFO, new ArrayList<String>());
        existing.put(Constants.CB_CONTENT_TYPE, "course");
        existing.put(Constants.CB_CONTENT_LIST, Arrays.asList("c1"));
        existing.put(Constants.END_DATE, new Date());
        existing.put(Constants.IS_APAR, Boolean.FALSE);
        // Intentionally no DRAFT_DATA key present (blank) to exercise updateDraftInfo's blank-draft branch.
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());
        req.put(Constants.NAME, "Updated Name");
        req.put(Constants.IS_APAR, Boolean.TRUE);

        SBApiResponse response = service.updateCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    // ================= publishCbPlan (additional branches) =================

    @Test
    void publishCbPlan_liveRepublish_parseExceptionAndDraftIsAparTrue() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.LIVE);
        existing.put(Constants.NAME, "OldName");
        existing.put(Constants.CB_ASSIGNMENT_TYPE_INFO, new ArrayList<String>());
        existing.put(Constants.END_DATE, new Date());
        Map<String, Object> draftMap = new HashMap<>();
        draftMap.put(Constants.END_DATE, "not-a-valid-date");
        draftMap.put(Constants.IS_APAR, Boolean.TRUE);
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(draftMap));
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(sbSuccess());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void publishCbPlan_liveRepublish_isAparInheritedFromPublishedPlan() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.LIVE);
        existing.put(Constants.NAME, "OldName");
        existing.put(Constants.CB_ASSIGNMENT_TYPE_INFO, new ArrayList<String>());
        existing.put(Constants.END_DATE, new Date());
        existing.put(Constants.IS_APAR, Boolean.TRUE);
        Map<String, Object> draftMap = new HashMap<>();
        draftMap.put(Constants.NAME, "NewName");
        draftMap.put(Constants.END_DATE, "2099-01-01");
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(draftMap));
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(sbSuccess());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void publishCbPlan_draftStatus_withExistingLookupEntries_updatesAndInsertsLookupRecords() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> dtoMap = new HashMap<>();
        dtoMap.put(Constants.NAME, "Plan1");
        dtoMap.put(Constants.CB_CONTENT_TYPE, "course");
        dtoMap.put(Constants.CB_CONTENT_LIST, Arrays.asList("c1"));
        dtoMap.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_CUSTOM_TYPE);
        dtoMap.put(Constants.CB_ASSIGNMENT_TYPE_INFO, Arrays.asList("userX", "userY"));
        dtoMap.put(Constants.END_DATE, "2099-12-31");
        dtoMap.put(Constants.IS_APAR, Boolean.TRUE);

        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.DRAFT);
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(dtoMap));
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(sbSuccess());

        Map<String, Object> lookupUserX = new HashMap<>();
        lookupUserX.put(Constants.CB_ASSIGNMENT_TYPE_INFO_KEY, "userX");
        lookupUserX.put(Constants.CB_IS_ACTIVE, false);
        lookupUserX.put(Constants.END_DATE, new Date(0));
        Map<String, Object> lookupOldUser = new HashMap<>();
        lookupOldUser.put(Constants.CB_ASSIGNMENT_TYPE_INFO_KEY, "oldUser");
        lookupOldUser.put(Constants.CB_IS_ACTIVE, true);
        lookupOldUser.put(Constants.END_DATE, new Date(0));
        lookupOldUser.put(Constants.IS_APAR, false);
        List<Map<String, Object>> lookupRows = new ArrayList<>();
        lookupRows.add(lookupUserX);
        lookupRows.add(lookupOldUser);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(lookupRows);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    // ================= readCbPlan (additional: live + custom type + draft data) =================

    @Test
    void readCbPlan_liveCustomTypeWithDraftData_success() throws Exception {
        Map<String, Object> draftMap = new HashMap<>();
        draftMap.put(Constants.CB_ASSIGNMENT_TYPE_INFO, Collections.singletonList("draftUser1"));

        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.STATUS, Constants.LIVE);
        existing.put(Constants.NAME, "Plan1");
        existing.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_CUSTOM_TYPE);
        existing.put(Constants.CB_ASSIGNMENT_TYPE_INFO, Collections.singletonList("liveUser1"));
        existing.put(Constants.CB_CONTENT_TYPE, "course");
        existing.put(Constants.CB_CONTENT_LIST, Collections.singletonList("c1"));
        existing.put(Constants.END_DATE, new Date());
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(draftMap));
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);

        org.mockito.Mockito.doAnswer(invocation -> {
            List<String> ids = invocation.getArgument(0);
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            for (String id : ids) {
                Map<String, String> info = new HashMap<>();
                info.put(Constants.FIRSTNAME, "Name-" + id);
                out.put(id, info);
            }
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        Map<String, Object> contentMap = new HashMap<>();
        contentMap.put(Constants.STATUS, Constants.LIVE);
        contentMap.put(Constants.NAME, "Course1");
        when(contentService.readContentFromCache(anyString(), any())).thenReturn(contentMap);

        SBApiResponse response = service.readCbPlan(UUID.randomUUID().toString(), "org1", "token");

        Map<String, Object> content = (Map<String, Object>) response.getResult().get(Constants.CONTENT);
        assertNotNull(content);
        assertNotNull(content.get(Constants.USER_DETAILS));
        assertNotNull(content.get(Constants.DRAFT_DATA));
    }

    // ================= getCBPlanListForUser_old (dead-code method, still public & reachable directly) =================

    @Test
    void getCBPlanListForUserOld_blankUserId_returnsResponseUnchanged() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("");

        SBApiResponse response = service.getCBPlanListForUser_old("org1", "token", false);

        assertNotNull(response);
    }

    @Test
    void getCBPlanListForUserOld_noUserFound_returnsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getCBPlanListForUser_old("org1", "user1", true);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void getCBPlanListForUserOld_noCbPlan_returnsOk() {
        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, null);
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getCBPlanListForUser_old("org1", "user1", true);

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void getCBPlanListForUserOld_withContent_coversCourseEnrichmentBranches() throws Exception {
        Map<String, Object> profileDetailsMap = new HashMap<>();
        List<Map<String, Object>> professionalDetails = new ArrayList<>();
        Map<String, Object> prof = new HashMap<>();
        prof.put(Constants.DESIGNATION, "Manager");
        professionalDetails.add(prof);
        profileDetailsMap.put(Constants.PROFESSIONAL_DETAILS, professionalDetails);
        profileDetailsMap.put(Constants.PROFILE_STATUS, Constants.VERIFIED);

        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, new ObjectMapper().writeValueAsString(profileDetailsMap));
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);

        Map<String, Object> activePlan = new HashMap<>();
        activePlan.put(Constants.CB_IS_ACTIVE, true);
        activePlan.put(Constants.CB_PLAN_ID_KEY, "plan1");
        activePlan.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_ALL_USERS_TYPE);
        activePlan.put(Constants.END_DATE, new Date());
        activePlan.put(Constants.CB_CONTENT_LIST, Arrays.asList("c1_rc", "c2", "c3", "c1_rc"));

        Map<String, Object> inactivePlan = new HashMap<>();
        inactivePlan.put(Constants.CB_IS_ACTIVE, false);
        inactivePlan.put(Constants.CB_CONTENT_LIST, Collections.singletonList("cX"));
        inactivePlan.put(Constants.END_DATE, new Date());

        List<Map<String, Object>> lookupResult = new ArrayList<>();
        lookupResult.add(activePlan);
        lookupResult.add(inactivePlan);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyList()))
                .thenReturn(lookupResult);

        Map<String, Object> rcContent = new HashMap<>();
        Map<String, Object> secureSettings = new HashMap<>();
        secureSettings.put(Constants.ORGANISATION, Collections.singletonList("org1"));
        rcContent.put(Constants.SECURE_SETTINGS, secureSettings);
        Map<String, Object> normalContent = new HashMap<>();
        normalContent.put(Constants.NAME, "Course2");

        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c1_rc"), any())).thenReturn(rcContent);
        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c2"), any())).thenReturn(normalContent);
        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c3"), any())).thenReturn(new HashMap<>());

        SBApiResponse response = service.getCBPlanListForUser_old("org1", "user1", true);

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    // ================= listCbPlan (additional branches) =================

    @Test
    void listCbPlan_draftStatusEntry_usesDraftDataFields() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.STATUS, Constants.DRAFT);
        Map<String, Object> searchBody = new HashMap<>();
        searchBody.put(Constants.FILTERS, filters);

        Map<String, Object> draftPlan = new HashMap<>();
        draftPlan.put(Constants.STATUS, Constants.DRAFT);
        draftPlan.put(Constants.DRAFT_DATA, mapperWriteValidDto());
        draftPlan.put(Constants.CREATED_BY, "user1");
        draftPlan.put(Constants.UPDATED_AT, new Date());

        List<Map<String, Object>> cbPlanList = new ArrayList<>();
        cbPlanList.add(draftPlan);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(cbPlanList);

        Map<String, Object> courseInfo = new HashMap<>();
        courseInfo.put(Constants.STATUS, Constants.LIVE);
        when(contentService.readContentFromCache(anyString(), anyList())).thenReturn(courseInfo);

        org.mockito.Mockito.doAnswer(invocation -> {
            List<String> ids = invocation.getArgument(0);
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            for (String id : ids) {
                Map<String, String> info = new HashMap<>();
                info.put(Constants.FIRSTNAME, "Name-" + id);
                out.put(id, info);
            }
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse response = service.listCbPlan(request(searchBody), "org1", "token");

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void listCbPlan_assignmentTypeFilterMismatch_filtersOutNonMatchingEntry() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.STATUS, Constants.LIVE);
        filters.put(Constants.CB_ASSIGNMENT_TYPE, "someOtherType");
        Map<String, Object> searchBody = new HashMap<>();
        searchBody.put(Constants.FILTERS, filters);

        Map<String, Object> mismatch = new HashMap<>();
        mismatch.put(Constants.STATUS, Constants.LIVE);
        mismatch.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_ALL_USERS_TYPE);
        mismatch.put(Constants.CREATED_BY, "user1");
        mismatch.put(Constants.UPDATED_AT, new Date());

        Map<String, Object> match = new HashMap<>();
        match.put(Constants.STATUS, Constants.LIVE);
        match.put(Constants.CB_ASSIGNMENT_TYPE, "someOtherType");
        match.put(Constants.CREATED_BY, "user1");
        match.put(Constants.UPDATED_AT, new Date());

        List<Map<String, Object>> cbPlanList = new ArrayList<>();
        cbPlanList.add(mismatch);
        cbPlanList.add(match);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(cbPlanList);

        org.mockito.Mockito.doAnswer(invocation -> {
            List<String> ids = invocation.getArgument(0);
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            for (String id : ids) {
                Map<String, String> info = new HashMap<>();
                info.put(Constants.FIRSTNAME, "Name-" + id);
                out.put(id, info);
            }
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse response = service.listCbPlan(request(searchBody), "org1", "token");

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void listCbPlan_contentTypeFilterMismatch_andDesignationTypeBranch() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.STATUS, Constants.LIVE);
        filters.put(Constants.CB_CONTENT_TYPE, "pdf");
        Map<String, Object> searchBody = new HashMap<>();
        searchBody.put(Constants.FILTERS, filters);

        Map<String, Object> mismatch = new HashMap<>();
        mismatch.put(Constants.STATUS, Constants.LIVE);
        mismatch.put(Constants.CB_CONTENT_TYPE, "course");
        mismatch.put(Constants.CREATED_BY, "user1");
        mismatch.put(Constants.UPDATED_AT, new Date());

        Map<String, Object> match = new HashMap<>();
        match.put(Constants.STATUS, Constants.LIVE);
        match.put(Constants.CB_CONTENT_TYPE, "pdf");
        match.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_DESIGNATION_TYPE);
        match.put(Constants.CB_ASSIGNMENT_TYPE_INFO, Collections.singletonList("Manager"));
        match.put(Constants.CREATED_BY, "user1");
        match.put(Constants.UPDATED_AT, new Date());

        List<Map<String, Object>> cbPlanList = new ArrayList<>();
        cbPlanList.add(mismatch);
        cbPlanList.add(match);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(cbPlanList);

        org.mockito.Mockito.doAnswer(invocation -> {
            List<String> ids = invocation.getArgument(0);
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            for (String id : ids) {
                Map<String, String> info = new HashMap<>();
                info.put(Constants.FIRSTNAME, "Name-" + id);
                out.put(id, info);
            }
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse response = service.listCbPlan(request(searchBody), "org1", "token");

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    private String mapperWriteValidDto() {
        try {
            return new ObjectMapper().writeValueAsString(validCbPlanDtoMap());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // ================= getCBPlanListForUser (3-arg, additional branches) =================

    @Test
    void getCBPlanListForUser_withProfileDesignationAndRcContentVisible_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");

        Map<String, Object> profileDetailsMap = new HashMap<>();
        List<Map<String, Object>> professionalDetails = new ArrayList<>();
        Map<String, Object> prof = new HashMap<>();
        prof.put(Constants.DESIGNATION, "Lead");
        professionalDetails.add(prof);
        profileDetailsMap.put(Constants.PROFESSIONAL_DETAILS, professionalDetails);
        profileDetailsMap.put(Constants.PROFILE_STATUS, Constants.VERIFIED);

        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, new ObjectMapper().writeValueAsString(profileDetailsMap));
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);

        Map<String, Object> aparPlan = new HashMap<>();
        aparPlan.put(Constants.CB_IS_ACTIVE, true);
        aparPlan.put(Constants.IS_APAR, true);
        aparPlan.put(Constants.CB_CONTENT_LIST, Collections.singletonList("c1_rc"));
        aparPlan.put(Constants.END_DATE, new Date());

        Map<String, Object> nonAparPlan = new HashMap<>();
        nonAparPlan.put(Constants.CB_IS_ACTIVE, true);
        nonAparPlan.put(Constants.IS_APAR, false);
        nonAparPlan.put(Constants.CB_CONTENT_LIST, Arrays.asList("c1_rc", "c2"));
        nonAparPlan.put(Constants.END_DATE, new Date());

        List<Map<String, Object>> lookupResult = new ArrayList<>();
        lookupResult.add(aparPlan);
        lookupResult.add(nonAparPlan);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyList()))
                .thenReturn(lookupResult);

        Map<String, Object> rcContent = new HashMap<>();
        Map<String, Object> secureSettings = new HashMap<>();
        secureSettings.put(Constants.ORGANISATION, Collections.singletonList("org1"));
        rcContent.put(Constants.SECURE_SETTINGS, secureSettings);
        Map<String, Object> normalContent = new HashMap<>();
        normalContent.put(Constants.NAME, "Course2");

        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c1_rc"), any())).thenReturn(rcContent);
        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c2"), any())).thenReturn(normalContent);

        SBApiResponse response = service.getCBPlanListForUser("org1", "user1", true);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(2, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getCBPlanListForUser_rcContentNotVisible_andContentReadFailure() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");

        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, null);
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);

        Map<String, Object> aparPlan = new HashMap<>();
        aparPlan.put(Constants.CB_IS_ACTIVE, true);
        aparPlan.put(Constants.IS_APAR, true);
        aparPlan.put(Constants.CB_CONTENT_LIST, Arrays.asList("c1_rc", "c3"));
        aparPlan.put(Constants.END_DATE, new Date());

        List<Map<String, Object>> lookupResult = new ArrayList<>();
        lookupResult.add(aparPlan);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyList()))
                .thenReturn(lookupResult);

        Map<String, Object> rcContentNoSecureSettings = new HashMap<>();
        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c1_rc"), any())).thenReturn(rcContentNoSecureSettings);
        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c3"), any())).thenReturn(new HashMap<>());

        SBApiResponse response = service.getCBPlanListForUser("org1", "user1", true);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getCBPlanListForUser_exception_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");

        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, null);
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.getCBPlanListForUser("org1", "user1", true);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ================= additional coverage for remaining branches =================

    @Test
    void updateCbPlan_liveWithAllowedFieldsOnly_updateSuccess() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.LIVE);
        existing.put(Constants.CB_PUBLISHED_BY, "user1");
        existing.put(Constants.IS_APAR, Boolean.FALSE);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());
        req.put(Constants.NAME, "Updated Live Name");
        req.put(Constants.IS_APAR, Boolean.TRUE);

        SBApiResponse response = service.updateCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void readCbPlan_draftStatus_success() throws Exception {
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.STATUS, Constants.DRAFT);
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(validCbPlanDtoMap()));
        existing.put(Constants.CREATED_BY, "user1");
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);

        Map<String, String> userInfo = new HashMap<>();
        userInfo.put(Constants.FIRSTNAME, "John");
        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            out.put("user1", userInfo);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        when(contentService.readContentFromCache(anyString(), any())).thenReturn(new HashMap<>());

        SBApiResponse response = service.readCbPlan(UUID.randomUUID().toString(), "org1", "token");

        assertNotNull(response.getResult().get(Constants.CONTENT));
    }

    @Test
    void getCBPlanListForUserOld_isAparPresentAndRcContentNotVisible_clearsContentDetails() throws Exception {
        Map<String, Object> profileDetailsMap = new HashMap<>();
        profileDetailsMap.put(Constants.PROFILE_STATUS, "NOT_VERIFIED");

        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, new ObjectMapper().writeValueAsString(profileDetailsMap));
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);

        Map<String, Object> activePlan = new HashMap<>();
        activePlan.put(Constants.CB_IS_ACTIVE, true);
        activePlan.put(Constants.CB_PLAN_ID_KEY, "plan1");
        activePlan.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_ALL_USERS_TYPE);
        activePlan.put(Constants.END_DATE, new Date());
        activePlan.put(Constants.IS_APAR, Boolean.TRUE);
        activePlan.put(Constants.CB_CONTENT_LIST, Collections.singletonList("c1_rc"));

        List<Map<String, Object>> lookupResult = new ArrayList<>();
        lookupResult.add(activePlan);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyList()))
                .thenReturn(lookupResult);

        Map<String, Object> rcContent = new HashMap<>();
        rcContent.put(Constants.NAME, "RcCourse");
        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c1_rc"), any())).thenReturn(rcContent);

        SBApiResponse response = service.getCBPlanListForUser_old("org1", "user1", true);

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getCBPlanListForUserOld_malformedProfileDetails_returnsInternalServerError() {
        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, "not-valid-json");
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);

        SBApiResponse response = service.getCBPlanListForUser_old("org1", "user1", true);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void listCbPlan_enrichUserInfo_parsesProfileDetailsForDesignation() throws Exception {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.STATUS, Constants.LIVE);
        Map<String, Object> searchBody = new HashMap<>();
        searchBody.put(Constants.FILTERS, filters);

        Map<String, Object> liveCustom = new HashMap<>();
        liveCustom.put(Constants.STATUS, Constants.LIVE);
        liveCustom.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_CUSTOM_TYPE);
        liveCustom.put(Constants.CB_ASSIGNMENT_TYPE_INFO, Collections.singletonList("user1"));
        liveCustom.put(Constants.CB_CONTENT_LIST, Collections.emptyList());
        liveCustom.put(Constants.CREATED_BY, "user2");
        liveCustom.put(Constants.UPDATED_AT, new Date());

        List<Map<String, Object>> cbPlanList = new ArrayList<>();
        cbPlanList.add(liveCustom);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(cbPlanList);

        Map<String, Object> profileDetailsMap = new HashMap<>();
        List<Map<String, Object>> professionalDetails = new ArrayList<>();
        Map<String, Object> prof = new HashMap<>();
        prof.put(Constants.DESIGNATION, "Director");
        professionalDetails.add(prof);
        profileDetailsMap.put(Constants.PROFESSIONAL_DETAILS, professionalDetails);
        String validProfileJson = new ObjectMapper().writeValueAsString(profileDetailsMap);

        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            List<String> ids = invocation.getArgument(0);
            for (String id : ids) {
                Map<String, String> info = new HashMap<>();
                info.put(Constants.FIRSTNAME, "John-" + id);
                if ("user2".equals(id)) {
                    info.put(Constants.PROFILE_DETAILS_KEY, "not-valid-json");
                } else {
                    info.put(Constants.PROFILE_DETAILS_KEY, validProfileJson);
                }
                out.put(id, info);
            }
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse response = service.listCbPlan(request(searchBody), "org1", "token");

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void listCbPlan_nonRetireStatusMismatch_isSkipped() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.STATUS, Constants.LIVE);
        Map<String, Object> searchBody = new HashMap<>();
        searchBody.put(Constants.FILTERS, filters);

        Map<String, Object> draftButFilterIsLive = new HashMap<>();
        draftButFilterIsLive.put(Constants.STATUS, Constants.DRAFT);
        draftButFilterIsLive.put(Constants.DRAFT_DATA, "{}");

        List<Map<String, Object>> cbPlanList = new ArrayList<>();
        cbPlanList.add(draftButFilterIsLive);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(cbPlanList);

        SBApiResponse response = service.listCbPlan(request(searchBody), "org1", "token");

        assertEquals(0, response.getResult().get(Constants.COUNT));
    }

    @Test
    void publishCbPlan_lookupUpdateFails_stillReturnsUpdatedStatus() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        Map<String, Object> dtoMap = new HashMap<>();
        dtoMap.put(Constants.NAME, "Plan1");
        dtoMap.put(Constants.CB_CONTENT_TYPE, "course");
        dtoMap.put(Constants.CB_CONTENT_LIST, Arrays.asList("c1"));
        dtoMap.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_CUSTOM_TYPE);
        dtoMap.put(Constants.CB_ASSIGNMENT_TYPE_INFO, Arrays.asList("userX"));
        dtoMap.put(Constants.END_DATE, "2099-12-31");
        dtoMap.put(Constants.IS_APAR, Boolean.TRUE);

        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.DRAFT);
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(dtoMap));
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN), anyMap(), anyMap())).thenReturn(mapSuccess());
        when(cassandraOperation.updateRecord(org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyMap())).thenReturn(mapFailure());

        Map<String, Object> lookupUserX = new HashMap<>();
        lookupUserX.put(Constants.CB_ASSIGNMENT_TYPE_INFO_KEY, "userX");
        lookupUserX.put(Constants.CB_IS_ACTIVE, true);
        lookupUserX.put(Constants.END_DATE, new Date(0));
        lookupUserX.put(Constants.IS_APAR, Boolean.FALSE);
        List<Map<String, Object>> lookupRows = new ArrayList<>();
        lookupRows.add(lookupUserX);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(lookupRows);

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void getCBPlanListForUser_rcContentNonEmptyButNotVisible_dropsContentDetails() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");

        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, null);
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);

        Map<String, Object> aparPlan = new HashMap<>();
        aparPlan.put(Constants.CB_IS_ACTIVE, true);
        aparPlan.put(Constants.IS_APAR, true);
        aparPlan.put(Constants.CB_CONTENT_LIST, Collections.singletonList("c1_rc"));
        aparPlan.put(Constants.END_DATE, new Date());

        List<Map<String, Object>> lookupResult = new ArrayList<>();
        lookupResult.add(aparPlan);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyList()))
                .thenReturn(lookupResult);

        // Non-empty content map but without SECURE_SETTINGS, so it's not "visible" and gets dropped.
        Map<String, Object> rcContentNonEmptyNoSecureSettings = new HashMap<>();
        rcContentNonEmptyNoSecureSettings.put(Constants.NAME, "RcCourseName");
        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c1_rc"), any()))
                .thenReturn(rcContentNonEmptyNoSecureSettings);

        SBApiResponse response = service.getCBPlanListForUser("org1", "user1", true);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    // ================= additional branch-coverage tests =================

    @Test
    void createCbPlan_jsonProcessingExceptionDuringDraftSerialization_returnsInternalServerError() throws Exception {
        ObjectMapper mockMapper = org.mockito.Mockito.mock(ObjectMapper.class);
        CbPlanServiceImpl localService = new CbPlanServiceImpl(
                accessTokenValidator, cassandraOperation, userUtilityService, contentService,
                serverProperties, mockMapper, kafkaProducer, cbExtServerProperties);
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        CbPlanDto dto = new CbPlanDto();
        dto.setName("Plan1");
        dto.setContentType("course");
        dto.setContentList(Arrays.asList("c1"));
        dto.setAssignmentType(Constants.CB_ALL_USERS_TYPE);
        dto.setAssignmentTypeInfo(new ArrayList<>());
        dto.setEndDate(new Date());
        dto.setIsApar(false);
        when(mockMapper.convertValue(any(), org.mockito.ArgumentMatchers.eq(CbPlanDto.class))).thenReturn(dto);
        when(mockMapper.writeValueAsString(any(CbPlanDto.class))).thenThrow(new JsonProcessingException("boom") {
        });

        SBApiResponse response = localService.createCbPlan(request(validCbPlanDtoMap()), "org1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void updateCbPlan_authorizedViaRole_notCreator_updateSuccess() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "someoneElse");
        existing.put(Constants.STATUS, Constants.DRAFT);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());
        req.put(Constants.NAME, "Updated Name");

        SBApiResponse response = service.updateCbPlan(request(req), "org1", "token", Arrays.asList("ORG_ADMIN"));

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void publishCbPlan_authorizedViaRole_notCreator_publishSuccess() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "someoneElse");
        existing.put(Constants.STATUS, Constants.DRAFT);
        existing.put(Constants.DRAFT_DATA, new ObjectMapper().writeValueAsString(validCbPlanDtoMap()));
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(sbSuccess());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.publishCbPlan(request(req), "org1", "token", Arrays.asList("ORG_ADMIN"));

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void retireCbPlan_authorizedViaRole_notCreator_retireSuccess() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "someoneElse");
        existing.put(Constants.STATUS, Constants.LIVE);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());

        SBApiResponse response = service.retireCbPlan(request(req), "org1", "token", Arrays.asList("ORG_ADMIN"));

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void updateCbPlan_liveIsAparBothTrue_notRemoving_updateSuccess() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.CREATED_BY, "user1");
        existing.put(Constants.STATUS, Constants.LIVE);
        existing.put(Constants.CB_PUBLISHED_BY, "user1");
        existing.put(Constants.IS_APAR, Boolean.TRUE);
        List<Map<String, Object>> found = new ArrayList<>();
        found.add(existing);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenReturn(found);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(mapSuccess());

        Map<String, Object> req = new HashMap<>();
        req.put(Constants.ID, UUID.randomUUID().toString());
        req.put(Constants.IS_APAR, Boolean.TRUE);

        SBApiResponse response = service.updateCbPlan(request(req), "org1", "token", new ArrayList<>());

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    @SuppressWarnings("unchecked")
    void listCbPlan_isAparAlreadyPresentNonNull_doesNotOverride() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.STATUS, Constants.LIVE);
        Map<String, Object> searchBody = new HashMap<>();
        searchBody.put(Constants.FILTERS, filters);

        Map<String, Object> liveCustom = new HashMap<>();
        liveCustom.put(Constants.STATUS, Constants.LIVE);
        liveCustom.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_ALL_USERS_TYPE);
        liveCustom.put(Constants.CREATED_BY, "user1");
        liveCustom.put(Constants.UPDATED_AT, new Date());
        liveCustom.put(Constants.IS_APAR, Boolean.TRUE);

        List<Map<String, Object>> cbPlanList = new ArrayList<>();
        cbPlanList.add(liveCustom);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(cbPlanList);

        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            List<String> ids = invocation.getArgument(0);
            for (String id : ids) {
                Map<String, String> info = new HashMap<>();
                info.put(Constants.FIRSTNAME, "John");
                out.put(id, info);
            }
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse response = service.listCbPlan(request(searchBody), "org1", "token");

        List<Map<String, Object>> content = (List<Map<String, Object>>) response.getResult().get(Constants.CONTENT);
        assertEquals(Boolean.TRUE, content.get(0).get(Constants.IS_APAR));
    }

    @Test
    @SuppressWarnings("unchecked")
    void listCbPlan_isAparKeyPresentButNullValue_setsToFalse() {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.STATUS, Constants.LIVE);
        Map<String, Object> searchBody = new HashMap<>();
        searchBody.put(Constants.FILTERS, filters);

        Map<String, Object> liveCustom = new HashMap<>();
        liveCustom.put(Constants.STATUS, Constants.LIVE);
        liveCustom.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_ALL_USERS_TYPE);
        liveCustom.put(Constants.CREATED_BY, "user1");
        liveCustom.put(Constants.UPDATED_AT, new Date());
        liveCustom.put(Constants.IS_APAR, null);

        List<Map<String, Object>> cbPlanList = new ArrayList<>();
        cbPlanList.add(liveCustom);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(cbPlanList);

        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            List<String> ids = invocation.getArgument(0);
            for (String id : ids) {
                Map<String, String> info = new HashMap<>();
                info.put(Constants.FIRSTNAME, "John");
                out.put(id, info);
            }
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse response = service.listCbPlan(request(searchBody), "org1", "token");

        List<Map<String, Object>> content = (List<Map<String, Object>>) response.getResult().get(Constants.CONTENT);
        assertEquals(Boolean.FALSE, content.get(0).get(Constants.IS_APAR));
    }

    @Test
    void getCBPlanListForUserOld_secureOrgListPresentButDoesNotContainUserOrg_dropsContent() throws Exception {
        Map<String, Object> profileDetailsMap = new HashMap<>();
        profileDetailsMap.put(Constants.PROFILE_STATUS, Constants.VERIFIED);
        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, new ObjectMapper().writeValueAsString(profileDetailsMap));
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);

        Map<String, Object> activePlan = new HashMap<>();
        activePlan.put(Constants.CB_IS_ACTIVE, true);
        activePlan.put(Constants.CB_PLAN_ID_KEY, "plan1");
        activePlan.put(Constants.CB_ASSIGNMENT_TYPE, Constants.CB_ALL_USERS_TYPE);
        activePlan.put(Constants.END_DATE, new Date());
        activePlan.put(Constants.CB_CONTENT_LIST, Collections.singletonList("c1_rc"));

        List<Map<String, Object>> lookupResult = new ArrayList<>();
        lookupResult.add(activePlan);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyList()))
                .thenReturn(lookupResult);

        Map<String, Object> rcContent = new HashMap<>();
        Map<String, Object> secureSettings = new HashMap<>();
        secureSettings.put(Constants.ORGANISATION, Collections.singletonList("otherOrg"));
        rcContent.put(Constants.SECURE_SETTINGS, secureSettings);
        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c1_rc"), any())).thenReturn(rcContent);

        SBApiResponse response = service.getCBPlanListForUser_old("org1", "user1", true);

        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getCBPlanListForUser_secureOrgListPresentButDoesNotContainUserOrg_dropsContent() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");

        Map<String, Object> profileDetailsMap = new HashMap<>();
        profileDetailsMap.put(Constants.PROFILE_STATUS, Constants.VERIFIED);
        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.PROFILE_DETAILS_KEY, new ObjectMapper().writeValueAsString(profileDetailsMap));
        List<Map<String, Object>> userResult = new ArrayList<>();
        userResult.add(userDetails);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(userResult);

        Map<String, Object> aparPlan = new HashMap<>();
        aparPlan.put(Constants.CB_IS_ACTIVE, true);
        aparPlan.put(Constants.IS_APAR, true);
        aparPlan.put(Constants.CB_CONTENT_LIST, Collections.singletonList("c1_rc"));
        aparPlan.put(Constants.END_DATE, new Date());

        List<Map<String, Object>> lookupResult = new ArrayList<>();
        lookupResult.add(aparPlan);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), org.mockito.ArgumentMatchers.eq(Constants.TABLE_CB_PLAN_LOOKUP), anyMap(), anyList()))
                .thenReturn(lookupResult);

        Map<String, Object> rcContent = new HashMap<>();
        Map<String, Object> secureSettings = new HashMap<>();
        secureSettings.put(Constants.ORGANISATION, Collections.singletonList("otherOrg"));
        rcContent.put(Constants.SECURE_SETTINGS, secureSettings);
        when(contentService.readContentFromCache(org.mockito.ArgumentMatchers.eq("c1_rc"), any())).thenReturn(rcContent);

        SBApiResponse response = service.getCBPlanListForUser("org1", "user1", true);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }
}
