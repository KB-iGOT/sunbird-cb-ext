package org.sunbird.ehrms.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class EhrmsProfileDetailImplTest {

    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private CbExtServerProperties serverConfig;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private RestTemplate restTemplate;
    @Mock private CassandraOperation cassandraOperation;

    private EhrmsProfileDetailImpl service;

    private static final String USER_ID = "user1";
    private static final String AUTH_TOKEN = "authToken";

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new EhrmsProfileDetailImpl(accessTokenValidator, serverConfig, redisCacheMgr, restTemplate,
                cassandraOperation);

        when(serverConfig.getEhrmsAuthUrl()).thenReturn("http://auth-url");
        when(serverConfig.getEhrmsAuthUserName()).thenReturn("username");
        when(serverConfig.getEhrmsAuthPassword()).thenReturn("password");
        when(serverConfig.getEhrmsDetailUrl()).thenReturn("http://detail-url");
        when(serverConfig.getRedisEhrmsTokenTimeOut()).thenReturn(600);
    }

    private Map<String, Object> cassandraResultWithProfileDetails(String profileDetailsJson) {
        Map<String, Object> innerMap = new HashMap<>();
        innerMap.put(Constants.PROFILE_DETAILS_LOWER, profileDetailsJson);
        Map<String, Object> result = new HashMap<>();
        result.put(USER_ID, innerMap);
        return result;
    }

    @Test
    void fetchEhrmsProfileDetail_emptyCassandraResult_returnsDefaultResponse() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.fetchEhrmsProfileDetail(USER_ID, AUTH_TOKEN);

        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void fetchEhrmsProfileDetail_noAdditionalProperties_returnsBadRequest() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), anyString()))
                .thenReturn(cassandraResultWithProfileDetails("{}"));

        SBApiResponse response = service.fetchEhrmsProfileDetail(USER_ID, AUTH_TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void fetchEhrmsProfileDetail_emptyAdditionalProperties_returnsBadRequest() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), anyString()))
                .thenReturn(cassandraResultWithProfileDetails("{\"additionalProperties\":{}}"));

        SBApiResponse response = service.fetchEhrmsProfileDetail(USER_ID, AUTH_TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void fetchEhrmsProfileDetail_missingExternalSystemId_returnsBadRequest() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), anyString()))
                .thenReturn(cassandraResultWithProfileDetails("{\"additionalProperties\":{\"externalSystemId\":\"\"}}"));

        SBApiResponse response = service.fetchEhrmsProfileDetail(USER_ID, AUTH_TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @SuppressWarnings("unchecked")
    @Test
    void fetchEhrmsProfileDetail_cachedToken_fetchesUserDetailsDirectly() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), anyString()))
                .thenReturn(cassandraResultWithProfileDetails("{\"additionalProperties\":{\"externalSystemId\":\"EMP123\"}}"));
        when(redisCacheMgr.getCache(Constants.EHRMS_USER_TOKEN)).thenReturn("cachedJwtToken");

        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put("name", "John Doe");
        ResponseEntity<Map> detailResponse = new ResponseEntity<>(userDetails, HttpStatus.OK);
        when(restTemplate.exchange(eq("http://detail-url"), eq(HttpMethod.POST), any(), eq(Map.class)))
                .thenReturn(detailResponse);

        SBApiResponse response = service.fetchEhrmsProfileDetail(USER_ID, AUTH_TOKEN);

        assertEquals("John Doe", response.getResult().get("name"));
        verify(restTemplate, org.mockito.Mockito.never()).exchange(eq("http://auth-url"), any(), any(), eq(String.class));
    }

    @SuppressWarnings("unchecked")
    @Test
    void fetchEhrmsProfileDetail_uncachedToken_fetchesJwtThenUserDetails() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), anyString()))
                .thenReturn(cassandraResultWithProfileDetails("{\"additionalProperties\":{\"externalSystemId\":\"EMP123\"}}"));
        when(redisCacheMgr.getCache(Constants.EHRMS_USER_TOKEN)).thenReturn(null);

        ResponseEntity<String> authResponse = new ResponseEntity<>("\"jwt-token-value\"", HttpStatus.OK);
        when(restTemplate.exchange(eq("http://auth-url"), eq(HttpMethod.POST), any(), eq(String.class)))
                .thenReturn(authResponse);

        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put("name", "Jane Doe");
        ResponseEntity<Map> detailResponse = new ResponseEntity<>(userDetails, HttpStatus.OK);
        when(restTemplate.exchange(eq("http://detail-url"), eq(HttpMethod.POST), any(), eq(Map.class)))
                .thenReturn(detailResponse);

        SBApiResponse response = service.fetchEhrmsProfileDetail(USER_ID, AUTH_TOKEN);

        assertEquals("Jane Doe", response.getResult().get("name"));
        verify(redisCacheMgr).putCache(Constants.EHRMS_USER_TOKEN, "jwt-token-value", 600);
    }

    @Test
    void fetchEhrmsProfileDetail_emptyJwtTokenFromAuth_returnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), anyString()))
                .thenReturn(cassandraResultWithProfileDetails("{\"additionalProperties\":{\"externalSystemId\":\"EMP123\"}}"));
        when(redisCacheMgr.getCache(Constants.EHRMS_USER_TOKEN)).thenReturn(null);

        ResponseEntity<String> authResponse = new ResponseEntity<>("", HttpStatus.OK);
        when(restTemplate.exchange(eq("http://auth-url"), eq(HttpMethod.POST), any(), eq(String.class)))
                .thenReturn(authResponse);

        SBApiResponse response = service.fetchEhrmsProfileDetail(USER_ID, AUTH_TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void fetchEhrmsProfileDetail_httpClientErrorException_setsErrorResponse() {
        String errorJson = "{\"error\":\"not found\"}";
        HttpClientErrorException exception = new HttpClientErrorException(HttpStatus.NOT_FOUND, "Not Found",
                errorJson.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), anyString()))
                .thenThrow(exception);

        SBApiResponse response = service.fetchEhrmsProfileDetail(USER_ID, AUTH_TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
        assertEquals("not found", response.getResult().get("error"));
    }

    @Test
    void fetchEhrmsProfileDetail_genericException_returnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), anyString()))
                .thenThrow(new RuntimeException("cassandra down"));

        SBApiResponse response = service.fetchEhrmsProfileDetail(USER_ID, AUTH_TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertNotEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void fetchEhrmsProfileDetail_jwtFetchHttpClientError_setsErrorResponseFromAuthCall() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), anyString()))
                .thenReturn(cassandraResultWithProfileDetails("{\"additionalProperties\":{\"externalSystemId\":\"EMP123\"}}"));
        when(redisCacheMgr.getCache(Constants.EHRMS_USER_TOKEN)).thenReturn(null);

        String errorJson = "{\"error\":\"unauthorized\"}";
        HttpClientErrorException exception = new HttpClientErrorException(HttpStatus.UNAUTHORIZED, "Unauthorized",
                errorJson.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
        when(restTemplate.exchange(eq("http://auth-url"), eq(HttpMethod.POST), any(), eq(String.class)))
                .thenThrow(exception);

        SBApiResponse response = service.fetchEhrmsProfileDetail(USER_ID, AUTH_TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
        assertEquals("unauthorized", response.getResult().get("error"));
    }

    @Test
    void fetchEhrmsProfileDetail_jwtFetchGenericException_returnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), anyString()))
                .thenReturn(cassandraResultWithProfileDetails("{\"additionalProperties\":{\"externalSystemId\":\"EMP123\"}}"));
        when(redisCacheMgr.getCache(Constants.EHRMS_USER_TOKEN)).thenReturn(null);

        when(restTemplate.exchange(eq("http://auth-url"), eq(HttpMethod.POST), any(), eq(String.class)))
                .thenThrow(new RuntimeException("auth service down"));

        SBApiResponse response = service.fetchEhrmsProfileDetail(USER_ID, AUTH_TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }
}
