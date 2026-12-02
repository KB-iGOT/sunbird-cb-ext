package org.sunbird.cbp.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SunbirdApiRequest;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.user.service.UserUtilityService;

import java.lang.reflect.Field;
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
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new CbPlanServiceImpl();
        service.accessTokenValidator = accessTokenValidator;
        service.cassandraOperation = cassandraOperation;
        service.userUtilityService = userUtilityService;
        service.contentService = contentService;
        service.serverProperties = serverProperties;
        service.kafkaProducer = kafkaProducer;
        setPrivateField("cbExtServerProperties", cbExtServerProperties);

        when(serverProperties.getCbPlanUpdatePublishAuthorizedRoles())
                .thenReturn(Collections.singletonList("ORG_ADMIN"));
    }

    private void setPrivateField(String name, Object value) throws Exception {
        Field field = CbPlanServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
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
}
