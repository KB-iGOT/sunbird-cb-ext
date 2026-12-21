package org.sunbird.user.registration.service;

import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchResponseSections;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.common.util.ProjectUtil.ESIndexType;
import org.sunbird.core.producer.Producer;
import org.sunbird.org.repository.CustomSelfRegistrationRepository;
import org.sunbird.org.service.ExtendedOrgService;
import org.sunbird.user.registration.model.UserRegistrationInfo;
import org.sunbird.user.registration.util.UserRegistrationStatus;
import org.sunbird.user.service.UserUtilityService;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserRegistrationServiceImplTest {

    @Mock private CbExtServerProperties serverProperties;
    @Mock private IndexerService indexerService;
    @Mock private Producer kafkaProducer;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private UserUtilityService userUtilityService;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private ExtendedOrgService extOrgService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private CustomSelfRegistrationRepository qrRegistrationCodeRepository;

    private UserRegistrationServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new UserRegistrationServiceImpl(serverProperties, indexerService, kafkaProducer,
                outboundRequestHandlerService, null, userUtilityService, redisCacheMgr, extOrgService,
                cassandraOperation, qrRegistrationCodeRepository);

        when(serverProperties.getBulkUploadGroupValue()).thenReturn(Collections.singletonList("GroupA"));
    }

    private UserRegistrationInfo validRegInfo() {
        UserRegistrationInfo info = new UserRegistrationInfo();
        info.setFirstName("John");
        info.setEmail("john@example.com");
        info.setSbOrgId("org1");
        info.setOrgName("Org One");
        info.setGroup("GroupA");
        info.setSource("web");
        info.setPhone("9876543210");
        return info;
    }

    // ---------- registerUser ----------

    @Test
    void registerUser_missingRequiredFieldsReturnsBadRequest() {
        UserRegistrationInfo info = new UserRegistrationInfo();

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void registerUser_phoneAlreadyExistsReturnsBadRequest() {
        UserRegistrationInfo info = validRegInfo();
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenReturn(false);
        when(userUtilityService.isUserExist(eq(Constants.PHONE), anyString())).thenReturn(true);

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.PHONE_NUMBER_EXIST_ERROR, response.getParams().getErrmsg());
    }

    // Note: registerUser branches that depend on indexerService.getEsResult() (ES SearchResponse)
    // are not covered here: the ES client's SearchResponse/SearchHits classes declare their
    // relevant accessors as final methods, which this project's active Mockito mock maker
    // (subclass byte-buddy) cannot intercept, so they cannot be meaningfully mocked from this
    // test without a project-wide Mockito mock-maker config change (out of scope here).

    @Test
    void registerUser_emailAndPhoneBothExistReturnsBadRequest() {
        UserRegistrationInfo info = validRegInfo();
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenReturn(true);
        when(userUtilityService.isUserExist(eq(Constants.PHONE), anyString())).thenReturn(true);

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.PHONE_NUMBER_EXIST_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void registerUser_neitherEmailNorPhoneExist_esLookupFailureReturnsBadRequest() {
        UserRegistrationInfo info = validRegInfo();
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenReturn(false);
        when(userUtilityService.isUserExist(eq(Constants.PHONE), anyString())).thenReturn(false);

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertNotNull(response.getParams().getErrmsg());
    }

    @Test
    void registerUser_emailExistsButPhoneDoesNot_esLookupFailureReturnsBadRequest() {
        UserRegistrationInfo info = validRegInfo();
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenReturn(true);
        when(userUtilityService.isUserExist(eq(Constants.PHONE), anyString())).thenReturn(false);

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertNotNull(response.getParams().getErrmsg());
    }

    @Test
    void registerUser_exceptionDuringProcessingReturnsBadRequest() {
        UserRegistrationInfo info = validRegInfo();
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void registerUser_invalidEmailReturnsBadRequest() {
        UserRegistrationInfo info = validRegInfo();
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("Invalid email format");

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid email format", response.getParams().getErrmsg());
    }

    @Test
    void registerUser_invalidPhonePatternReturnsBadRequest() {
        UserRegistrationInfo info = validRegInfo();
        info.setPhone("123");
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid phone number", response.getParams().getErrmsg());
    }

    @Test
    void registerUser_invalidGroupReturnsBadRequest() {
        UserRegistrationInfo info = validRegInfo();
        info.setGroup("NotAllowedGroup");
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertNotNull(response.getParams().getErrmsg());
        assertEquals(true, response.getParams().getErrmsg().startsWith("Invalid Group"));
    }

    // ---------- getUserRegistrationDetails ----------

    @Test
    void getUserRegistrationDetails_successReturnsResult() {
        Map<String, Object> esObject = new HashMap<>();
        esObject.put("registrationCode", "REG-1");
        esObject.put("email", "a@b.com");
        when(indexerService.readEntity(anyString(), anyString(), eq("REG-1"))).thenReturn(esObject);

        SBApiResponse response = service.getUserRegistrationDetails("REG-1");

        assertNotNull(response.getResult().get(Constants.RESULT));
    }

    @Test
    void getUserRegistrationDetails_failureReturnsInternalServerError() {
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.readEntity("userreg", "_doc", "REG-1")).thenThrow(new RuntimeException("es down"));

        SBApiResponse response = service.getUserRegistrationDetails("REG-1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- getDeptDetails ----------

    @Test
    void getDeptDetails_cacheMissFetchesFromApiAndCaches() {
        when(redisCacheMgr.getCache(Constants.DEPARTMENT_LIST_CACHE_NAME)).thenReturn(null);
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getSbOrgSearchPath()).thenReturn("/org/search");

        Map<String, Object> content = new HashMap<>();
        content.put("identifier", "org1");
        content.put("channel", "Channel1");
        Map<String, Object> responseMap = new HashMap<>();
        responseMap.put("count", 1);
        responseMap.put("content", Collections.singletonList(content));
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put("response", responseMap);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put("result", resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/org/search"), anyMap())).thenReturn(apiResponse);
        when(serverProperties.getUserRegistrationDeptExcludeList()).thenReturn(Collections.singletonList("someOtherId"));
        when(serverProperties.getMasterOrgListFileName()).thenReturn("non-existent-master-org-list.txt");

        SBApiResponse response = service.getDeptDetails();

        assertEquals(1, response.getResult().get(Constants.COUNT));
        assertNotNull(response.getResult().get(Constants.CONTENT));
        verify(redisCacheMgr).putCache(eq(Constants.DEPARTMENT_LIST_CACHE_NAME), any());
    }

    @Test
    void getDeptDetails_exceptionReturnsInternalServerError() {
        when(redisCacheMgr.getCache(anyString())).thenThrow(new RuntimeException("cache down"));

        SBApiResponse response = service.getDeptDetails();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void getDeptDetails_cacheHitWithEmptyMapStillFetchesFromApi() {
        when(redisCacheMgr.getCache(Constants.DEPARTMENT_LIST_CACHE_NAME)).thenReturn("{}");
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getSbOrgSearchPath()).thenReturn("/org/search");

        Map<String, Object> content = new HashMap<>();
        content.put("identifier", "org1");
        content.put("channel", "Channel1");
        Map<String, Object> responseMap = new HashMap<>();
        responseMap.put("count", 1);
        responseMap.put("content", Collections.singletonList(content));
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put("response", responseMap);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put("result", resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/org/search"), anyMap())).thenReturn(apiResponse);
        when(serverProperties.getUserRegistrationDeptExcludeList()).thenReturn(Collections.singletonList("someOtherId"));
        when(serverProperties.getMasterOrgListFileName()).thenReturn("non-existent-master-org-list.txt");

        SBApiResponse response = service.getDeptDetails();

        assertEquals(1, response.getResult().get(Constants.COUNT));
        assertNotNull(response.getResult().get(Constants.CONTENT));
    }

    @Test
    void getDeptDetails_emptyOrgListReturnsInternalServerError() {
        when(redisCacheMgr.getCache(Constants.DEPARTMENT_LIST_CACHE_NAME)).thenReturn(null);
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getSbOrgSearchPath()).thenReturn("/org/search");

        Map<String, Object> responseMap = new HashMap<>();
        responseMap.put("count", 0);
        responseMap.put("content", Collections.emptyList());
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put("response", responseMap);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put("result", resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/org/search"), anyMap())).thenReturn(apiResponse);
        when(serverProperties.getUserRegistrationDeptExcludeList()).thenReturn(Collections.emptyList());
        when(serverProperties.getMasterOrgListFileName()).thenReturn("non-existent-master-org-list.txt");

        SBApiResponse response = service.getDeptDetails();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertNotNull(response.getParams().getErrmsg());
    }

    // ---------- generateOTP ----------

    private Map<String, Object> otpRequest(String key, String type) {
        Map<String, Object> inner = new HashMap<>();
        if (key != null) {
            inner.put(Constants.KEY, key);
        }
        if (type != null) {
            inner.put(Constants.TYPE, type);
        }
        Map<String, Object> outer = new HashMap<>();
        outer.put("request", inner);
        return outer;
    }

    @Test
    void generateOTP_missingKeyReturnsBadRequest() {
        SBApiResponse response = service.generateOTP(otpRequest(null, "sms"));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertNotNull(response.getParams().getErrmsg());
    }

    @Test
    void generateOTP_successReturnsAcceptedStatus() {
        when(userUtilityService.emailValidation(anyString(), eq(true))).thenReturn("");
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getSbOTPGeneratePath()).thenReturn("/otp/generate");

        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/otp/generate"), anyMap(), anyMap()))
                .thenReturn(apiResponse);

        SBApiResponse response = service.generateOTP(otpRequest("john@example.com", Constants.EMAIL));

        assertEquals(Constants.SUCCESS.toUpperCase(), response.getParams().getStatus());
    }

    @Test
    void generateOTP_tooManyRequestsReturnsBadRequestWithError() {
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getSbOTPGeneratePath()).thenReturn("/otp/generate");

        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, "rate limited");
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, Constants.TOO_MANY_REQUESTS);
        apiResponse.put(Constants.PARAMS, params);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/otp/generate"), anyMap(), anyMap()))
                .thenReturn(apiResponse);

        SBApiResponse response = service.generateOTP(otpRequest("9876543210", "sms"));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void generateOTP_resourceNotFoundStillReturnsBadRequest() {
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getSbOTPGeneratePath()).thenReturn("/otp/generate");

        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, "not found");
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, Constants.RESOURCE_NOT_FOUND);
        apiResponse.put(Constants.PARAMS, params);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/otp/generate"), anyMap(), anyMap()))
                .thenReturn(apiResponse);

        SBApiResponse response = service.generateOTP(otpRequest("9876543210", "sms"));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void generateOTP_exceptionDuringProcessingReturnsBadRequest() {
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getSbOTPGeneratePath()).thenReturn("/otp/generate");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("otp service down"));

        SBApiResponse response = service.generateOTP(otpRequest("9876543210", "sms"));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void generateOTP_clientErrorReturnsBadRequest() {
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getSbOTPGeneratePath()).thenReturn("/otp/generate");

        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, "client error");
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, Constants.CLIENT_ERROR);
        apiResponse.put(Constants.PARAMS, params);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/otp/generate"), anyMap(), anyMap()))
                .thenReturn(apiResponse);

        SBApiResponse response = service.generateOTP(otpRequest("9876543210", "sms"));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void generateOTP_serverErrorReturnsBadRequest() {
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getSbOTPGeneratePath()).thenReturn("/otp/generate");

        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, "server error");
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, Constants.SERVER_ERROR);
        apiResponse.put(Constants.PARAMS, params);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/otp/generate"), anyMap(), anyMap()))
                .thenReturn(apiResponse);

        SBApiResponse response = service.generateOTP(otpRequest("9876543210", "sms"));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void generateOTP_unknownResponseCodeDefaultsToBadRequest() {
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getSbOTPGeneratePath()).thenReturn("/otp/generate");

        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, "unknown error");
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "SOME_UNKNOWN_CODE");
        apiResponse.put(Constants.PARAMS, params);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/otp/generate"), anyMap(), anyMap()))
                .thenReturn(apiResponse);

        SBApiResponse response = service.generateOTP(otpRequest("9876543210", "sms"));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------- initiateCreateUserFlow ----------

    private Map<String, Object> userRegEsDoc(String sbOrgId, String registrationLink) {
        Map<String, Object> doc = new HashMap<>();
        doc.put("registrationCode", "REG-1");
        doc.put("sbOrgId", sbOrgId);
        doc.put("orgName", "Org One");
        doc.put("mapId", "map1");
        if (registrationLink != null) {
            doc.put("registrationLink", registrationLink);
        }
        return doc;
    }

    @Test
    void initiateCreateUserFlow_existingOrgSelfRegisterSuccess() {
        when(indexerService.readEntity(anyString(), anyString(), eq("REG-1")))
                .thenReturn(userRegEsDoc("org1", null));
        when(userUtilityService.selfRegisterUser(any())).thenReturn(true);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        service.initiateCreateUserFlow("REG-1");

        verify(userUtilityService).selfRegisterUser(any());
        verify(indexerService).updateEntity(anyString(), anyString(), eq("REG-1"), anyMap());
    }

    @Test
    void initiateCreateUserFlow_newOrgCreationFailsReturnsEarly() {
        when(indexerService.readEntity(anyString(), anyString(), eq("REG-1")))
                .thenReturn(userRegEsDoc("null", null));
        SBApiResponse orgResponse = new SBApiResponse();
        orgResponse.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        when(extOrgService.createOrgForUserRegistration(anyMap())).thenReturn(orgResponse);

        service.initiateCreateUserFlow("REG-1");

        verify(userUtilityService, never()).selfRegisterUser(any());
        verify(indexerService, never()).updateEntity(anyString(), anyString(), anyString(), anyMap());
    }

    @Test
    void initiateCreateUserFlow_registrationLinkCreateUserFails() {
        when(indexerService.readEntity(anyString(), anyString(), eq("REG-1")))
                .thenReturn(userRegEsDoc("org1", "https://example.com/crp/1"));
        when(userUtilityService.customRegisterUser(any())).thenReturn(false);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        service.initiateCreateUserFlow("REG-1");

        verify(userUtilityService).customRegisterUser(any());
        verify(userUtilityService, never()).selfRegisterUser(any());
    }

    /** A bean whose getter throws, forcing Jackson's writeValueAsString(...) to fail. */
    public static class UnserializableBean {
        public String getValue() {
            throw new RuntimeException("cannot serialize");
        }
    }

    @Test
    void initiateCreateUserFlow_newOrgCreationFails_writeValueAsStringThrows_isIgnored() {
        when(indexerService.readEntity(anyString(), anyString(), eq("REG-1")))
                .thenReturn(userRegEsDoc("null", null));
        SBApiResponse orgResponse = new SBApiResponse();
        orgResponse.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        orgResponse.getResult().put("bad", new UnserializableBean());
        when(extOrgService.createOrgForUserRegistration(anyMap())).thenReturn(orgResponse);

        service.initiateCreateUserFlow("REG-1");

        verify(userUtilityService, never()).selfRegisterUser(any());
    }

    @Test
    void initiateCreateUserFlow_exceptionHandledGracefully() {
        when(indexerService.readEntity(anyString(), anyString(), eq("REG-1"))).thenReturn(null);

        service.initiateCreateUserFlow("REG-1");

        verify(userUtilityService, never()).selfRegisterUser(any());
    }

    @Test
    void initiateCreateUserFlow_customRegisterUserSucceeds() {
        when(indexerService.readEntity(anyString(), anyString(), eq("REG-1")))
                .thenReturn(userRegEsDoc("org1", "https://example.com/crp/1"));
        when(userUtilityService.customRegisterUser(any())).thenReturn(true);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.NOT_FOUND);

        service.initiateCreateUserFlow("REG-1");

        verify(userUtilityService).customRegisterUser(any());
        verify(userUtilityService, never()).selfRegisterUser(any());
        verify(indexerService).updateEntity(anyString(), anyString(), eq("REG-1"), anyMap());
    }

    @Test
    void initiateCreateUserFlow_newOrgCreationSucceeds() {
        when(indexerService.readEntity(anyString(), anyString(), eq("REG-1")))
                .thenReturn(userRegEsDoc("null", null));
        SBApiResponse orgResponse = new SBApiResponse();
        orgResponse.setResponseCode(HttpStatus.OK);
        orgResponse.getResult().put(Constants.ORGANIZATION_ID, "newOrg1");
        when(extOrgService.createOrgForUserRegistration(anyMap())).thenReturn(orgResponse);
        when(userUtilityService.selfRegisterUser(any())).thenReturn(true);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        service.initiateCreateUserFlow("REG-1");

        verify(userUtilityService).selfRegisterUser(any());
    }

    @Test
    void initiateCreateUserFlow_selfRegisterUserFails_marksStatusFailed() {
        when(indexerService.readEntity(anyString(), anyString(), eq("REG-1")))
                .thenReturn(userRegEsDoc("org1", null));
        when(userUtilityService.selfRegisterUser(any())).thenReturn(false);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        service.initiateCreateUserFlow("REG-1");

        verify(userUtilityService).selfRegisterUser(any());
        verify(indexerService).updateEntity(anyString(), anyString(), eq("REG-1"), anyMap());
    }

    // ---------- getApprovedDomains ----------

    @Test
    void getApprovedDomains_successReturnsDomainsList() {
        Map<String, Object> preApprovedRecord = new HashMap<>();
        preApprovedRecord.put(Constants.CONTEXT_NAME, "preapproved.com");
        Map<String, Object> approvedRecord = new HashMap<>();
        approvedRecord.put(Constants.CONTEXT_NAME, "approved.com");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_MASTER_DATA), anyMap(), any()))
                .thenReturn(Collections.singletonList(preApprovedRecord))
                .thenReturn(Collections.singletonList(approvedRecord));

        SBApiResponse response = service.getApprovedDomains();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        Object domains = response.getResult().get(Constants.DOMAINS);
        assertNotNull(domains);
    }

    @Test
    void getApprovedDomains_emptyReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_MASTER_DATA), anyMap(), any()))
                .thenReturn(Collections.emptyList());

        SBApiResponse response = service.getApprovedDomains();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void getApprovedDomains_exceptionReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), any()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.getApprovedDomains();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- emailValidation / extractIdFromUrl ----------

    @Test
    void emailValidation_delegatesToUserUtilityService() {
        when(userUtilityService.emailValidation("a@b.com", true)).thenReturn("valid");

        String result = service.emailValidation("a@b.com");

        assertEquals("valid", result);
    }

    @Test
    void extractIdFromUrl_matchesPattern() {
        assertEquals("123", UserRegistrationServiceImpl.extractIdFromUrl("https://example.com/crp/123"));
    }

    @Test
    void extractIdFromUrl_noMatchReturnsNull() {
        assertNull(UserRegistrationServiceImpl.extractIdFromUrl("https://example.com/other/123"));
    }

    // ---------- validateRegistrationDates (private, invoked via reflection) ----------

    private Object invokeValidateRegistrationDates(UserRegistrationInfo info) throws Exception {
        java.lang.reflect.Method method = UserRegistrationServiceImpl.class
                .getDeclaredMethod("validateRegistrationDates", UserRegistrationInfo.class);
        method.setAccessible(true);
        return method.invoke(service, info);
    }

    @Test
    void validateRegistrationDates_missingUniqueCode_returnsEmptyString() throws Exception {
        UserRegistrationInfo info = new UserRegistrationInfo();
        info.setSbOrgId("org1");
        info.setRegistrationLink("https://example.com/other/123");

        Object result = invokeValidateRegistrationDates(info);

        assertEquals("", result);
    }

    @Test
    void validateRegistrationDates_noRegistrationDataFound_returnsMessage() throws Exception {
        UserRegistrationInfo info = new UserRegistrationInfo();
        info.setSbOrgId("org1");
        info.setRegistrationLink("https://example.com/crp/123");
        when(qrRegistrationCodeRepository.findAllByOrgIdAndUniqueId("org1", "123")).thenReturn(null);

        Object result = invokeValidateRegistrationDates(info);

        assertEquals("No registration data found", result);
    }

    @Test
    void validateRegistrationDates_activePeriod_returnsEmptyString() throws Exception {
        UserRegistrationInfo info = new UserRegistrationInfo();
        info.setSbOrgId("org1");
        info.setRegistrationLink("https://example.com/crp/123");

        java.time.ZonedDateTime now = java.time.ZonedDateTime.now(java.time.ZoneId.of(Constants.ASIA_CALCUTTA_TIMEZONE));
        java.time.format.DateTimeFormatter formatter = java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
        String startDate = now.minusDays(1).format(formatter);
        String endDate = now.plusDays(1).format(formatter);

        org.sunbird.org.model.CustomeSelfRegistrationEntity entity = org.sunbird.org.model.CustomeSelfRegistrationEntity
                .builder()
                .orgId("org1")
                .id("123")
                .status(Constants.ACTIVE)
                .startDate(startDate)
                .endDate(endDate)
                .build();
        when(qrRegistrationCodeRepository.findAllByOrgIdAndUniqueId("org1", "123")).thenReturn(entity);

        Object result = invokeValidateRegistrationDates(info);

        assertEquals("", result);
    }

    @Test
    void validateRegistrationDates_expiredPeriod_returnsExpiredMessage() throws Exception {
        UserRegistrationInfo info = new UserRegistrationInfo();
        info.setSbOrgId("org1");
        info.setRegistrationLink("https://example.com/crp/123");

        java.time.ZonedDateTime now = java.time.ZonedDateTime.now(java.time.ZoneId.of(Constants.ASIA_CALCUTTA_TIMEZONE));
        java.time.format.DateTimeFormatter formatter = java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
        String startDate = now.minusDays(5).format(formatter);
        String endDate = now.minusDays(1).format(formatter);

        org.sunbird.org.model.CustomeSelfRegistrationEntity entity = org.sunbird.org.model.CustomeSelfRegistrationEntity
                .builder()
                .orgId("org1")
                .id("123")
                .status(Constants.ACTIVE)
                .startDate(startDate)
                .endDate(endDate)
                .build();
        when(qrRegistrationCodeRepository.findAllByOrgIdAndUniqueId("org1", "123")).thenReturn(entity);

        Object result = invokeValidateRegistrationDates(info);

        assertEquals("Registration Time Period is expired", result);
    }

    @Test
    void validateRegistrationDates_blankDates_returnsEmptyString() throws Exception {
        UserRegistrationInfo info = new UserRegistrationInfo();
        info.setSbOrgId("org1");
        info.setRegistrationLink("https://example.com/crp/123");

        org.sunbird.org.model.CustomeSelfRegistrationEntity entity = org.sunbird.org.model.CustomeSelfRegistrationEntity
                .builder()
                .orgId("org1")
                .id("123")
                .status(Constants.ACTIVE)
                .startDate("")
                .endDate("")
                .build();
        when(qrRegistrationCodeRepository.findAllByOrgIdAndUniqueId("org1", "123")).thenReturn(entity);

        Object result = invokeValidateRegistrationDates(info);

        assertEquals("", result);
    }

    @Test
    void validateRegistrationDates_validDatesButInactiveStatus_returnsExpiredMessage() throws Exception {
        UserRegistrationInfo info = new UserRegistrationInfo();
        info.setSbOrgId("org1");
        info.setRegistrationLink("https://example.com/crp/123");

        java.time.ZonedDateTime now = java.time.ZonedDateTime.now(java.time.ZoneId.of(Constants.ASIA_CALCUTTA_TIMEZONE));
        java.time.format.DateTimeFormatter formatter = java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
        String startDate = now.minusDays(1).format(formatter);
        String endDate = now.plusDays(1).format(formatter);

        org.sunbird.org.model.CustomeSelfRegistrationEntity entity = org.sunbird.org.model.CustomeSelfRegistrationEntity
                .builder()
                .orgId("org1")
                .id("123")
                .status("INACTIVE")
                .startDate(startDate)
                .endDate(endDate)
                .build();
        when(qrRegistrationCodeRepository.findAllByOrgIdAndUniqueId("org1", "123")).thenReturn(entity);

        Object result = invokeValidateRegistrationDates(info);

        assertEquals("Registration Time Period is expired", result);
    }

    // ---------- getRegistrationObject (private, invoked via reflection) ----------

    private Object invokeGetRegistrationObject(UserRegistrationInfo info) throws Exception {
        java.lang.reflect.Method method = UserRegistrationServiceImpl.class
                .getDeclaredMethod("getRegistrationObject", UserRegistrationInfo.class);
        method.setAccessible(true);
        return method.invoke(service, info);
    }

    @Test
    void getRegistrationObject_newRegistrationGeneratesCodeAndSetsCreatedOn() throws Exception {
        UserRegistrationInfo info = validRegInfo();
        info.setPosition("Manager");
        info.setMapId("map1");
        when(serverProperties.getUserRegCodePrefix()).thenReturn("REG");

        org.sunbird.user.registration.model.UserRegistration result =
                (org.sunbird.user.registration.model.UserRegistration) invokeGetRegistrationObject(info);

        assertNotNull(result.getRegistrationCode());
        assertEquals(true, result.getRegistrationCode().startsWith("REG-map1-"));
        assertEquals("Manager", result.getPosition());
        assertEquals("CREATED", result.getStatus());
    }

    @Test
    void getRegistrationObject_existingRegistrationCodeSetsUpdatedOn() throws Exception {
        UserRegistrationInfo info = validRegInfo();
        info.setRegistrationCode("EXISTING-CODE");

        org.sunbird.user.registration.model.UserRegistration result =
                (org.sunbird.user.registration.model.UserRegistration) invokeGetRegistrationObject(info);

        assertEquals(true, result.getUpdatedOn() > 0);
    }

    // ---------- queryBuilder (private, invoked via reflection) ----------

    @Test
    void queryBuilder_buildsSearchSourceBuilderFromMap() throws Exception {
        java.lang.reflect.Method method = UserRegistrationServiceImpl.class
                .getDeclaredMethod("queryBuilder", Map.class);
        method.setAccessible(true);
        Map<String, Object> mustMatch = new HashMap<>();
        mustMatch.put(Constants.EMAIL, "a@b.com");

        Object result = method.invoke(service, mustMatch);

        assertNotNull(result);
    }

    // ---------- updateValues (private, invoked via reflection) ----------

    @Test
    void updateValues_copiesFieldsFromRegistrationInfo() throws Exception {
        java.lang.reflect.Method method = UserRegistrationServiceImpl.class
                .getDeclaredMethod("updateValues", org.sunbird.user.registration.model.UserRegistration.class,
                        UserRegistrationInfo.class);
        method.setAccessible(true);

        org.sunbird.user.registration.model.UserRegistration userReg =
                new org.sunbird.user.registration.model.UserRegistration();
        UserRegistrationInfo info = validRegInfo();
        info.setOrganisationType("Private");
        info.setOrganisationSubType("Corporate");
        info.setSbRootOrgId("rootOrg1");

        method.invoke(service, userReg, info);

        assertEquals("Org One", userReg.getOrgName());
        assertEquals("Org One", userReg.getChannel());
        assertEquals("Private", userReg.getOrganisationType());
        assertEquals("Corporate", userReg.getOrganisationSubType());
        assertEquals("rootOrg1", userReg.getSbRootOrgId());
        assertEquals("org1", userReg.getSbOrgId());
    }

    // ---------- isPreApprovedDomain (private, invoked via reflection) ----------

    @Test
    void isPreApprovedDomain_delegatesToUserUtilityService() throws Exception {
        java.lang.reflect.Method method = UserRegistrationServiceImpl.class
                .getDeclaredMethod("isPreApprovedDomain", String.class);
        method.setAccessible(true);
        when(userUtilityService.isApprovedDomains(eq("example.com"), anyString())).thenReturn(true);

        Object result = method.invoke(service, "john@example.com");

        assertEquals(true, result);
    }

    // ---------- isApprovedDomains (private, invoked via reflection) ----------

    @Test
    void isApprovedDomains_returnsTrueWhenRecordsFound() throws Exception {
        java.lang.reflect.Method method = UserRegistrationServiceImpl.class
                .getDeclaredMethod("isApprovedDomains", String.class, String.class);
        method.setAccessible(true);
        Map<String, Object> recordMap = new HashMap<>();
        recordMap.put(Constants.CONTEXT_NAME, "example.com");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_MASTER_DATA), anyMap(), any())).thenReturn(Collections.singletonList(recordMap));

        Object result = method.invoke(service, "example.com", Constants.USER_REGISTRATION_DOMAIN);

        assertEquals(true, result);
    }

    @Test
    void isApprovedDomains_returnsFalseWhenNoRecordsFound() throws Exception {
        java.lang.reflect.Method method = UserRegistrationServiceImpl.class
                .getDeclaredMethod("isApprovedDomains", String.class, String.class);
        method.setAccessible(true);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_MASTER_DATA), anyMap(), any())).thenReturn(Collections.emptyList());

        Object result = method.invoke(service, "example.com", Constants.USER_REGISTRATION_DOMAIN);

        assertEquals(false, result);
    }

    // ---------- registerUser (ES-backed branches: getUserRegistrationDocument / create-vs-update / status outcomes) ----------
    // These build REAL org.elasticsearch SearchResponse/SearchHits/SearchHit instances (rather than mocking those
    // final classes directly) so that getUserRegistrationDocument(...) can be driven to return both a null result
    // and a populated UserRegistration, exercising the previously-unreached create/update/status branches below it.

    private SearchResponse buildSearchResponseWithSource(Map<String, Object> sourceMap) throws Exception {
        SearchHit[] hitArray;
        long total;
        if (sourceMap == null) {
            hitArray = new SearchHit[0];
            total = 0L;
        } else {
            SearchHit hit = new SearchHit(0);
            byte[] json = new ObjectMapper().writeValueAsBytes(sourceMap);
            hit.sourceRef(new BytesArray(json));
            hitArray = new SearchHit[] { hit };
            total = 1L;
        }
        SearchHits hits = new SearchHits(hitArray, total, 1f);
        SearchResponseSections sections = new SearchResponseSections(hits, null, null, false, null, null, 1);
        return new SearchResponse(sections, null, 1, 1, 0, 1L, new ShardSearchFailure[0], SearchResponse.Clusters.EMPTY);
    }

    @Test
    void registerUser_newRegistration_blankSbOrgIdWithMapId_createSuccess_firesRegisterEvent() throws Exception {
        UserRegistrationInfo info = validRegInfo();
        info.setSbOrgId("");
        info.setMapId("map1");
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenReturn(false);
        when(userUtilityService.isUserExist(eq(Constants.PHONE), anyString())).thenReturn(false);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.getEsResult(anyString(), anyString(), any(SearchSourceBuilder.class), any(ESIndexType.class)))
                .thenReturn(buildSearchResponseWithSource(null));
        when(serverProperties.getUserRegCodePrefix()).thenReturn("REG");
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.CREATED);
        when(userUtilityService.isApprovedDomains(anyString(), anyString())).thenReturn(false);
        when(serverProperties.getUserRegistrationTopic()).thenReturn("register-topic");

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.ACCEPTED, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.RESULT));
        verify(indexerService).addEntity(anyString(), anyString(), anyString(), anyMap());
        verify(indexerService, never()).updateEntity(anyString(), anyString(), anyString(), anyMap());
        verify(kafkaProducer).push(eq("register-topic"), any());
    }

    @Test
    void registerUser_newRegistration_preApprovedDomain_firesAutoCreateEvent() throws Exception {
        UserRegistrationInfo info = validRegInfo();
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenReturn(false);
        when(userUtilityService.isUserExist(eq(Constants.PHONE), anyString())).thenReturn(false);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.getEsResult(anyString(), anyString(), any(SearchSourceBuilder.class), any(ESIndexType.class)))
                .thenReturn(buildSearchResponseWithSource(null));
        when(serverProperties.getUserRegCodePrefix()).thenReturn("REG");
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);
        when(userUtilityService.isApprovedDomains(anyString(), anyString())).thenReturn(true);
        when(serverProperties.getUserRegistrationAutoCreateUserTopic()).thenReturn("auto-topic");

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.ACCEPTED, response.getResponseCode());
        verify(kafkaProducer).push(eq("auto-topic"), any());
    }

    @Test
    void registerUser_newRegistration_indexingFails_returnsInternalServerError() throws Exception {
        UserRegistrationInfo info = validRegInfo();
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenReturn(false);
        when(userUtilityService.isUserExist(eq(Constants.PHONE), anyString())).thenReturn(false);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.getEsResult(anyString(), anyString(), any(SearchSourceBuilder.class), any(ESIndexType.class)))
                .thenReturn(buildSearchResponseWithSource(null));
        when(serverProperties.getUserRegCodePrefix()).thenReturn("REG");
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.NOT_FOUND);

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals("Failed to add details to ES Service", response.getParams().getErrmsg());
        verify(kafkaProducer, never()).push(any(), any());
    }

    @Test
    void registerUser_existingFailedRegistration_updatesDocAndFiresRegisterEvent() throws Exception {
        UserRegistrationInfo info = validRegInfo();
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenReturn(false);
        when(userUtilityService.isUserExist(eq(Constants.PHONE), anyString())).thenReturn(false);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");

        Map<String, Object> existingDoc = new HashMap<>();
        existingDoc.put("email", "john@example.com");
        existingDoc.put("registrationCode", "REG-EXIST-1");
        existingDoc.put("status", UserRegistrationStatus.FAILED.name());
        when(indexerService.getEsResult(anyString(), anyString(), any(SearchSourceBuilder.class), any(ESIndexType.class)))
                .thenReturn(buildSearchResponseWithSource(existingDoc));
        when(indexerService.updateEntity(anyString(), anyString(), eq("REG-EXIST-1"), anyMap())).thenReturn(RestStatus.OK);
        when(userUtilityService.isApprovedDomains(anyString(), anyString())).thenReturn(false);
        when(serverProperties.getUserRegistrationTopic()).thenReturn("register-topic");

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.ACCEPTED, response.getResponseCode());
        verify(indexerService).updateEntity(anyString(), anyString(), eq("REG-EXIST-1"), anyMap());
        verify(indexerService, never()).addEntity(anyString(), anyString(), anyString(), anyMap());
        verify(kafkaProducer).push(eq("register-topic"), any());
    }

    @Test
    void registerUser_existingActiveRegistration_emailExistsError() throws Exception {
        UserRegistrationInfo info = validRegInfo();
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenReturn(false);
        when(userUtilityService.isUserExist(eq(Constants.PHONE), anyString())).thenReturn(false);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");

        Map<String, Object> existingDoc = new HashMap<>();
        existingDoc.put("email", "john@example.com");
        existingDoc.put("registrationCode", "REG-EXIST-2");
        existingDoc.put("status", UserRegistrationStatus.CREATED.name());
        when(indexerService.getEsResult(anyString(), anyString(), any(SearchSourceBuilder.class), any(ESIndexType.class)))
                .thenReturn(buildSearchResponseWithSource(existingDoc));

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.EMAIL_EXIST_ERROR, response.getParams().getErrmsg());
        verify(indexerService, never()).addEntity(anyString(), anyString(), anyString(), anyMap());
        verify(indexerService, never()).updateEntity(anyString(), anyString(), anyString(), anyMap());
    }

    @Test
    void registerUser_withInvalidRegistrationLink_returnsOkWithValidationMessage() throws Exception {
        UserRegistrationInfo info = validRegInfo();
        info.setRegistrationLink("https://example.com/crp/123");
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenReturn(false);
        when(userUtilityService.isUserExist(eq(Constants.PHONE), anyString())).thenReturn(false);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.getEsResult(anyString(), anyString(), any(SearchSourceBuilder.class), any(ESIndexType.class)))
                .thenReturn(buildSearchResponseWithSource(null));
        when(qrRegistrationCodeRepository.findAllByOrgIdAndUniqueId("org1", "123")).thenReturn(null);

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals("No registration data found", response.getResult().get(Constants.RESULT));
        verify(indexerService, never()).addEntity(anyString(), anyString(), anyString(), anyMap());
        verify(kafkaProducer, never()).push(any(), any());
    }

    @Test
    void registerUser_withValidRegistrationLinkNoCrpId_firesAutoCreateEvent() throws Exception {
        UserRegistrationInfo info = validRegInfo();
        info.setRegistrationLink("https://example.com/other/123");
        when(userUtilityService.emailValidation(anyString(), any(Boolean.class))).thenReturn("");
        when(userUtilityService.isUserExist(eq(Constants.EMAIL), anyString())).thenReturn(false);
        when(userUtilityService.isUserExist(eq(Constants.PHONE), anyString())).thenReturn(false);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.getEsResult(anyString(), anyString(), any(SearchSourceBuilder.class), any(ESIndexType.class)))
                .thenReturn(buildSearchResponseWithSource(null));
        when(serverProperties.getUserRegCodePrefix()).thenReturn("REG");
        when(indexerService.addEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.CREATED);
        when(serverProperties.getUserRegistrationAutoCreateUserTopic()).thenReturn("auto-topic2");

        SBApiResponse response = service.registerUser(info);

        assertEquals(HttpStatus.ACCEPTED, response.getResponseCode());
        verify(kafkaProducer).push(eq("auto-topic2"), any());
    }

    // ---------- initiateCreateUserFlow (interrupted during org-creation settle delay) ----------

    @Test
    void initiateCreateUserFlow_newOrgCreationSucceeds_interruptedDuringSleep_logsAndContinues() {
        when(indexerService.readEntity(anyString(), anyString(), eq("REG-1")))
                .thenReturn(userRegEsDoc("null", null));
        SBApiResponse orgResponse = new SBApiResponse();
        orgResponse.setResponseCode(HttpStatus.OK);
        orgResponse.getResult().put(Constants.ORGANIZATION_ID, "newOrg1");
        when(extOrgService.createOrgForUserRegistration(anyMap())).thenReturn(orgResponse);
        when(userUtilityService.selfRegisterUser(any())).thenReturn(true);
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        Thread.currentThread().interrupt();
        try {
            service.initiateCreateUserFlow("REG-1");
        } finally {
            Thread.interrupted(); // clear interrupt flag so it doesn't bleed into other tests
        }

        verify(userUtilityService).selfRegisterUser(any());
    }

    // ---------- getDeptDetails (real master-org-list file read on cache miss) ----------

    @Test
    void getDeptDetails_cacheMissReadsRealMasterOrgListFile_addsNonDuplicateOrgs() {
        when(redisCacheMgr.getCache(Constants.DEPARTMENT_LIST_CACHE_NAME)).thenReturn(null);
        when(serverProperties.getSbUrl()).thenReturn("http://sb");
        when(serverProperties.getSbOrgSearchPath()).thenReturn("/org/search");

        Map<String, Object> content = new HashMap<>();
        content.put("identifier", "org1");
        content.put("channel", "Ministry of Coal");
        Map<String, Object> responseMap = new HashMap<>();
        responseMap.put("count", 1);
        responseMap.put("content", Collections.singletonList(content));
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put("response", responseMap);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put("result", resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/org/search"), anyMap())).thenReturn(apiResponse);
        when(serverProperties.getUserRegistrationDeptExcludeList()).thenReturn(Collections.singletonList("someOtherId"));
        // Real resource file (src/main/resources/OrgMasterList.txt) with 705 non-blank entries, one of which
        // ("Ministry of Coal") matches the API-returned channel above and must be skipped as a duplicate.
        when(serverProperties.getMasterOrgListFileName()).thenReturn("OrgMasterList.txt");

        SBApiResponse response = service.getDeptDetails();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(705, response.getResult().get(Constants.COUNT));
        verify(redisCacheMgr).putCache(eq(Constants.DEPARTMENT_LIST_CACHE_NAME), any());
    }

    // ---------- generateOTP (email-type validation failure path) ----------

    @Test
    void generateOTP_emailValidationFails_returnsBadRequestWithValidationError() {
        when(userUtilityService.emailValidation(anyString(), eq(true))).thenReturn("Invalid email address");

        SBApiResponse response = service.generateOTP(otpRequest("bad-email", Constants.EMAIL));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid email address", response.getParams().getErrmsg());
    }
}
