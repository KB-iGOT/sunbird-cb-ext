package org.sunbird.assessment.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.Constants;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.when;

class OffensiveDataFlagServiceImplTest {

    @Mock private CassandraOperation cassandraOperation;
    @Mock private AccessTokenValidator accessTokenValidator;

    private OffensiveDataFlagServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.initMocks(this);
        service = new OffensiveDataFlagServiceImpl();
        setField("cassandraOperation", cassandraOperation);
        setField("accessTokenValidator", accessTokenValidator);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = OffensiveDataFlagServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private Map<String, Object> requestWrapper(Map<String, Object> inner) {
        Map<String, Object> outer = new HashMap<>();
        outer.put(Constants.REQUEST, inner);
        return outer;
    }

    // ---------- createFlag ----------

    @Test
    void createFlag_blankUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.createFlag(requestWrapper(new HashMap<>()), "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void createFlag_missingMandatoryFields_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        SBApiResponse response = service.createFlag(requestWrapper(new HashMap<>()), "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void createFlag_success_returnsDefaultResponse() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.CONTEXT_TYPE, "course");
        inner.put(Constants.CONTEXT_TYPE_ID, "course1");
        SBApiResponse insertResp = new SBApiResponse();
        insertResp.getResult().put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResp);

        SBApiResponse response = service.createFlag(requestWrapper(inner), "token1");

        assertEquals(Constants.CREATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void createFlag_insertFails_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.CONTEXT_TYPE, "course");
        inner.put(Constants.CONTEXT_TYPE_ID, "course1");
        SBApiResponse insertResp = new SBApiResponse();
        insertResp.getResult().put(Constants.RESPONSE, "FAILED");
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResp);

        SBApiResponse response = service.createFlag(requestWrapper(inner), "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- updateFlag ----------

    @Test
    void updateFlag_blankUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.updateFlag("token1", requestWrapper(new HashMap<>()));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void updateFlag_missingContextStatus_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.CONTEXT_TYPE, "course");
        inner.put(Constants.CONTEXT_TYPE_ID, "course1");
        // Missing CONTEXT_STATUS, required for update type.

        SBApiResponse response = service.updateFlag("token1", requestWrapper(inner));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void updateFlag_success_returnsUpdatedStatus() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.CONTEXT_TYPE, "course");
        inner.put(Constants.CONTEXT_TYPE_ID, "course1");
        inner.put(Constants.CONTEXT_STATUS, "APPROVED");
        inner.put(Constants.ADDITIONAL_PARAMS, "extra");
        Map<String, Object> updateResp = new HashMap<>();
        updateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResp);

        SBApiResponse response = service.updateFlag("token1", requestWrapper(inner));

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void updateFlag_cassandraFailureResponse_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.CONTEXT_TYPE, "course");
        inner.put(Constants.CONTEXT_TYPE_ID, "course1");
        inner.put(Constants.CONTEXT_STATUS, "APPROVED");
        Map<String, Object> updateResp = new HashMap<>();
        updateResp.put(Constants.RESPONSE, "FAILED");
        updateResp.put(Constants.ERROR_MESSAGE, "db error");
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResp);

        SBApiResponse response = service.updateFlag("token1", requestWrapper(inner));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("db error", response.getParams().getErrmsg());
    }

    @Test
    void updateFlag_cassandraThrows_returnsBadRequestWithExceptionMessage() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.CONTEXT_TYPE, "course");
        inner.put(Constants.CONTEXT_TYPE_ID, "course1");
        inner.put(Constants.CONTEXT_STATUS, "APPROVED");
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.updateFlag("token1", requestWrapper(inner));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- getFlaggedData ----------

    @Test
    void getFlaggedData_nullUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.getFlaggedData("token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getFlaggedData_validUserId_returnsContentAndCount() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(records);

        SBApiResponse response = service.getFlaggedData("token1");

        assertNotNull(response.getResult().get("Content"));
        assertEquals(1, response.getResult().get("Count"));
    }
}
