package org.sunbird.profile.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import org.apache.poi.ss.usermodel.Workbook;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.bpreports.postgres.repository.WfStatusEntityRepository;
import org.sunbird.cache.DataCacheMgr;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.core.cipher.DecryptServiceImpl;
import org.sunbird.core.producer.Producer;
import org.sunbird.org.service.ExtendedOrgService;
import org.sunbird.storage.service.StorageServiceImpl;
import org.sunbird.user.report.UserReportService;
import org.sunbird.user.service.UserUtilityService;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ProfileServiceImplTest {

    @Mock private CbExtServerProperties serverConfig;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private UserUtilityService userUtilityService;
    @Mock private IndexerService indexerService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private ExtendedOrgService extOrgService;
    @Mock private StorageServiceImpl storageService;
    @Mock private ContentService contentService;
    @Mock private UserReportService reportService;
    @Mock private DecryptServiceImpl decryptService;
    @Mock private Producer kafkaProducer;
    @Mock private DataCacheMgr dataCacheMgr;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private WfStatusEntityRepository wfStatusEntityRepository;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private OTPValidator otpValidator;

    private ProfileServiceImpl service;

    private static final String SECRET = "mySuperSecretKeyForJwtSigningTests123456";

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.initMocks(this);
        service = new ProfileServiceImpl();
        setField("serverConfig", serverConfig);
        setField("outboundRequestHandlerService", outboundRequestHandlerService);
        setField("userUtilityService", userUtilityService);
        setField("mapper", new ObjectMapper());
        setField("indexerService", indexerService);
        setField("cassandraOperation", cassandraOperation);
        setField("extOrgService", extOrgService);
        setField("storageService", storageService);
        setField("contentService", contentService);
        setField("reportService", reportService);
        setField("decryptService", decryptService);
        setField("kafkaProducer", kafkaProducer);
        setField("dataCacheMgr", dataCacheMgr);
        setField("accessTokenValidator", accessTokenValidator);
        setField("serverProperties", serverConfig);
        setField("wfStatusEntityRepository", wfStatusEntityRepository);
        setField("redisCacheMgr", redisCacheMgr);
        setField("otpValidator", otpValidator);

        when(serverConfig.getSbUrl()).thenReturn("http://sb");
        when(serverConfig.getLmsUserUpdatePath()).thenReturn("/update");
        when(serverConfig.getLmsUserUpdatePrivatePath()).thenReturn("/updatePrivate");
        when(serverConfig.getWfServiceHost()).thenReturn("http://wf");
        when(serverConfig.getWfServiceTransitionPath()).thenReturn("/transition");
        when(serverConfig.getLmsUserMigratePath()).thenReturn("/migrate");
        when(serverConfig.getLmsUserMigrateV2Path()).thenReturn("/migrateV2");
        when(serverConfig.getLmsDataSyncPath()).thenReturn("/sync");
        when(serverConfig.getPendingRequestsToNewMDOPath()).thenReturn("/pending");
        when(serverConfig.getProfileAboutmeMaxLength()).thenReturn(100);
        when(serverConfig.getSecretKeyTokenValidation()).thenReturn(SECRET);
        when(serverConfig.getBulkUploadContainerName()).thenReturn("container");
        when(serverConfig.getUserBulkUploadTopic()).thenReturn("bulk-topic");
        when(serverConfig.getBulkUploadStatusFields()).thenReturn(new ArrayList<>());
        when(serverConfig.getBulkUploadEmailNotificationList()).thenReturn(new ArrayList<>());
        when(serverConfig.getOrgOnboardingIndex()).thenReturn("org-index");
        when(serverConfig.getEsProfileIndexType()).thenReturn("profile-type");
        when(serverConfig.getMdoAdminUpdateUsers()).thenReturn("mdoAdminUpdateUsers");
        when(serverConfig.getBulkUploadGroupValue()).thenReturn(Arrays.asList("group1"));
        when(serverConfig.getEsAutoCompleteSearchFields()).thenReturn(Arrays.asList("firstname"));
        when(serverConfig.getEsAutoCompleteIncludeFields()).thenReturn(new String[]{"firstname"});
        when(serverConfig.getEsDefaultResultLimit()).thenReturn(10);
        when(serverConfig.getSbEsUserProfileIndex()).thenReturn("user-index");
        when(serverConfig.getCsvDelimiter()).thenReturn(',');
        when(serverConfig.getLmsUserSignUpPath()).thenReturn("/signup");
        when(serverConfig.getSbAssignRolePath()).thenReturn("/assignRole");
        when(serverConfig.getSbAssignPublicRolePath()).thenReturn("/assignPublicRole");
        when(serverConfig.getSbSendNotificationEmailPath()).thenReturn("/notify");
        when(serverConfig.getLmsOTPVerifyPath()).thenReturn("/otpVerify");
        when(serverConfig.getLearnerServiceHost()).thenReturn("http://learner");
        when(serverConfig.getOrgSearchUrl()).thenReturn("/orgSearch");
        when(serverConfig.getSbApiKey()).thenReturn("api-key");
        when(serverConfig.getOrgSearchLimit()).thenReturn(50);
        when(serverConfig.getStatus()).thenReturn(1);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = ProfileServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private Map<String, Object> wrapRequest(Map<String, Object> inner) {
        Map<String, Object> outer = new HashMap<>();
        outer.put(Constants.REQUEST, inner);
        return outer;
    }

    private Map<String, Object> baseProfileDetails() {
        Map<String, Object> pd = new HashMap<>();
        return pd;
    }

    private Map<String, Object> patchOkResponse() {
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, Constants.OK);
        return resp;
    }

    private Map<String, Object> patchFailResponse(String responseCodeVal, String errMsg) {
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, responseCodeVal);
        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, errMsg);
        resp.put(Constants.PARAMS, params);
        return resp;
    }

    // ================= validateRequest =================

    @Test
    void validateRequest_valid() {
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.USER_ID, "user1");
        req.put(Constants.PROFILE_DETAILS, Collections.singletonMap("key1", "val1"));
        assertTrue(service.validateRequest(req));
    }

    @Test
    void validateRequest_missingUserId_returnsFalse() {
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.PROFILE_DETAILS, Collections.singletonMap("key1", "val1"));
        assertFalse(service.validateRequest(req));
    }

    @Test
    void validateRequest_missingProfileDetails_returnsFalse() {
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.USER_ID, "user1");
        assertFalse(service.validateRequest(req));
    }

    // ================= checkDepartment =================

    @Test
    void checkDepartment_withProfessionalDetails_returnsName() throws Exception {
        Map<String, Object> prof = new HashMap<>();
        prof.put(Constants.NAME, "NewDept");
        Map<String, Object> profile = new HashMap<>();
        profile.put(Constants.PROFESSIONAL_DETAILS, Collections.singletonList(prof));
        assertEquals("NewDept", service.checkDepartment(profile));
    }

    @Test
    void checkDepartment_withoutProfessionalDetails_returnsNull() throws Exception {
        Map<String, Object> profile = new HashMap<>();
        assertEquals(null, service.checkDepartment(profile));
    }

    // ================= approvalFields / adminApprovalFields =================

    @Test
    void approvalFields_cached_returnsCachedList() {
        List<String> cached = Arrays.asList("field1", "field2");
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY)).thenReturn(cached);
        assertEquals(cached, service.approvalFields());
    }

    @Test
    void approvalFields_fromCassandra_whenNotCached() {
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY)).thenReturn(null);
        Map<String, Object> data = new HashMap<>();
        data.put(Constants.VALUE, "f1,f2");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_SYSTEM_SETTINGS), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(data));

        List<String> result = service.approvalFields();
        assertEquals(Arrays.asList("f1", "f2"), result);
    }

    @Test
    void approvalFields_notFoundInCassandra_returnsEmptyList() {
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY)).thenReturn(null);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(new ArrayList<>());

        assertEquals(new ArrayList<>(), service.approvalFields());
    }

    @Test
    void adminApprovalFields_cached_returnsCachedList() {
        List<String> cached = Arrays.asList("adminField1");
        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(cached);
        assertEquals(cached, service.adminApprovalFields());
    }

    @Test
    void adminApprovalFields_fromCassandra() {
        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(null);
        Map<String, Object> data = new HashMap<>();
        data.put(Constants.VALUE, "a1,a2");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_SYSTEM_SETTINGS), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(data));

        assertEquals(Arrays.asList("a1", "a2"), service.adminApprovalFields());
    }

    // ================= getVerifiedProfileSchema / getCustodianOrgId / getCustodianOrgChannel =================

    @Test
    void getVerifiedProfileSchema_cached() {
        when(dataCacheMgr.getStringFromCache(Constants.VERIFIED_PROFILE_FIELDS_KEY)).thenReturn("{\"schema\":true}");
        assertEquals("{\"schema\":true}", service.getVerifiedProfileSchema());
    }

    @Test
    void getVerifiedProfileSchema_fromCassandraWhenNotCached() {
        when(dataCacheMgr.getStringFromCache(Constants.VERIFIED_PROFILE_FIELDS_KEY)).thenReturn("");
        Map<String, Object> data = new HashMap<>();
        data.put(Constants.VALUE, "{\"schema\":true}");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(data));

        assertEquals("{\"schema\":true}", service.getVerifiedProfileSchema());
    }

    @Test
    void getCustodianOrgId_cached() {
        when(dataCacheMgr.getStringFromCache(Constants.CUSTODIAN_ORG_ID)).thenReturn("custId1");
        assertEquals("custId1", service.getCustodianOrgId());
    }

    @Test
    void getCustodianOrgChannel_cached() {
        when(dataCacheMgr.getStringFromCache(Constants.CUSTODIAN_ORG_CHANNEL)).thenReturn("custChannel1");
        assertEquals("custChannel1", service.getCustodianOrgChannel());
    }

    // ================= validateJsonAgainstSchema =================

    private String simpleSchema() {
        return "{\"$schema\": \"http://json-schema.org/draft-04/schema#\",\"type\": \"object\",\"properties\": "
                + "{\"userId\": {\"type\": \"string\"}},\"required\": [\"userId\"]}";
    }

    @Test
    void validateJsonAgainstSchema_valid_returnsTrue() {
        when(dataCacheMgr.getStringFromCache(Constants.VERIFIED_PROFILE_FIELDS_KEY)).thenReturn(simpleSchema());
        Map<String, Object> profile = new HashMap<>();
        profile.put("userId", "u1");
        assertTrue(service.validateJsonAgainstSchema(profile));
    }

    @Test
    void validateJsonAgainstSchema_invalid_returnsFalse() {
        when(dataCacheMgr.getStringFromCache(Constants.VERIFIED_PROFILE_FIELDS_KEY)).thenReturn(simpleSchema());
        Map<String, Object> profile = new HashMap<>();
        // missing required "userId"
        assertFalse(service.validateJsonAgainstSchema(profile));
    }

    @Test
    void validateJsonAgainstSchema_malformedSchema_throwsRuntimeException() {
        when(dataCacheMgr.getStringFromCache(Constants.VERIFIED_PROFILE_FIELDS_KEY)).thenReturn("not-a-json");
        Map<String, Object> profile = new HashMap<>();
        assertThrows(RuntimeException.class, () -> service.validateJsonAgainstSchema(profile));
    }

    // ================= getGroupList =================

    @Test
    void getGroupList_success() {
        SBApiResponse response = service.getGroupList();
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getGroupList_emptyList_returnsInternalServerError() {
        when(serverConfig.getBulkUploadGroupValue()).thenReturn(new ArrayList<>());
        SBApiResponse response = service.getGroupList();
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= validateToken =================

    private String buildToken(Map<String, String> subjectMap) throws Exception {
        String subjectJson = new ObjectMapper().writeValueAsString(subjectMap);
        return Jwts.builder().setSubject(subjectJson).signWith(SignatureAlgorithm.HS256, SECRET).compact();
    }

    @Test
    void validateToken_valid_returnsContextType() throws Exception {
        Map<String, String> claims = new HashMap<>();
        claims.put(Constants.CONTEXT_TYPE, "someValue");
        String token = buildToken(claims);

        String result = service.validateToken(token);
        assertEquals(Constants.CONTEXT_TYPE, result);
    }

    @Test
    void validateToken_missingContextType_returnsError() throws Exception {
        Map<String, String> claims = new HashMap<>();
        claims.put("otherKey", "value");
        String token = buildToken(claims);

        String result = service.validateToken(token);
        assertEquals(Constants.ERROR, result);
    }

    @Test
    void validateToken_malformed_throwsException() {
        assertThrows(Exception.class, () -> service.validateToken("not-a-valid-jwt-token"));
    }

    // ================= profileUpdate (4-arg and 5-arg) =================

    @Test
    void profileUpdate_missingUserId_returnsBadRequest() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.PROFILE_DETAILS, new HashMap<>());
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void profileUpdate_tokenMismatch_returnsBadRequest() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, Collections.singletonMap("key1", "val1"));
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("otherUser");

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid UserId in the request", response.getParams().getErrmsg());
    }

    @Test
    void profileUpdate_4ArgOverload_validatesUserToken() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, Collections.singletonMap("key1", "val1"));
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("otherUser");

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid UserId in the request", response.getParams().getErrmsg());
    }

    @Test
    void profileUpdate_employmentDetailsTooLong_returnsBadRequest() {
        Map<String, Object> empDetails = new HashMap<>();
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 200; i++) {
            sb.append("a");
        }
        empDetails.put(Constants.ABOUT_ME, sb.toString());

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.EMPLOYMENTDETAILS, empDetails);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains("About me"));
    }

    @Test
    void profileUpdate_phoneEmailExists_returnsBadRequest() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, "dup@test.com");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(userUtilityService.isUserExist(Constants.EMAIL, "dup@test.com")).thenReturn(true);

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.EMAIL_EXIST_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void profileUpdate_sameOrganization_returnsBadRequest() {
        Map<String, Object> prof = new HashMap<>();
        prof.put(Constants.NAME, "SameDept");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFESSIONAL_DETAILS, Collections.singletonList(prof));

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY)).thenReturn(new ArrayList<>());

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.CHANNEL, "SameDept");
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.SAME_ORGANIZATION_MSG, response.getParams().getErrmsg());
    }

    @Test
    void profileUpdate_cadreDetailsMissingMandatoryFields_returnsBadRequest() {
        Map<String, Object> cadreDetails = new HashMap<>();
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE_ID, "id1"); // missing other mandatory fields

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.CADRE_DETAILS, cadreDetails);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY)).thenReturn(new ArrayList<>());

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.CHANNEL, "someDept");
        Map<String, Object> existingProfile = new HashMap<>();
        existingProfile.put(Constants.CADRE_DETAILS, new HashMap<>());
        usersReadData.put(Constants.PROFILE_DETAILS, existingProfile);
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains("Missing mandatory attributes"));
    }

    @Test
    void profileUpdate_success_patchOk() {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.FIRSTNAME, "NewFirstName");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY)).thenReturn(new ArrayList<>());

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.CHANNEL, "someDept");
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        assertEquals(Constants.SUCCESS, response.getResult().get(Constants.RESPONSE));
    }

    @Test
    void profileUpdate_patchClientError_returnsBadRequest() {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.FIRSTNAME, "NewFirstName");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY)).thenReturn(new ArrayList<>());

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.CHANNEL, "someDept");
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), anyMap()))
                .thenReturn(patchFailResponse(Constants.CLIENT_ERROR, "Bad data supplied"));

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void profileUpdate_patchServerError_returnsInternalServerError() {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.FIRSTNAME, "NewFirstName");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY)).thenReturn(new ArrayList<>());

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.CHANNEL, "someDept");
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), anyMap()))
                .thenReturn(patchFailResponse("SERVER_ERROR", "internal failure"));

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void profileUpdate_exception_returnsInternalServerError() {
        // request map missing REQUEST key entirely -> requestData is null -> NPE in validateRequest -> caught
        Map<String, Object> request = new HashMap<>();

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void profileUpdate_transitionWorkflowSuccess_withBooleanApprovalField() {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("verifiedKarmayogi", Boolean.TRUE);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY))
                .thenReturn(Collections.singletonList("verifiedKarmayogi"));

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.CHANNEL, "someDept");
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        Map<String, Object> workflowResult = new HashMap<>();
        Map<String, Object> resultValue = new HashMap<>();
        resultValue.put(Constants.STATUS, Constants.OK);
        workflowResult.put(Constants.RESULT, resultValue);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://wf/transition"), any(), anyMap()))
                .thenReturn(workflowResult);

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void profileUpdate_transitionWorkflowFailure_returnsInternalServerError() {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("verifiedKarmayogi", Boolean.TRUE);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY))
                .thenReturn(Collections.singletonList("verifiedKarmayogi"));

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.CHANNEL, "someDept");
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        Map<String, Object> workflowResult = new HashMap<>();
        Map<String, Object> resultValue = new HashMap<>();
        resultValue.put(Constants.STATUS, "FAIL");
        workflowResult.put(Constants.RESULT, resultValue);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://wf/transition"), any(), anyMap()))
                .thenReturn(workflowResult);

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= orgProfileUpdate =================

    @Test
    void orgProfileUpdate_missingOrgId_returnsBadRequest() throws Exception {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.PROFILE_DETAILS, new HashMap<>());
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse response = service.orgProfileUpdate(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void orgProfileUpdate_createNew_success() throws Exception {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.ORG_ID, "org1");
        inner.put(Constants.PROFILE_DETAILS, Collections.singletonMap("key1", "value1"));
        Map<String, Object> request = wrapRequest(inner);

        when(indexerService.readEntity(anyString(), anyString(), eq("org1"))).thenReturn(null);
        when(indexerService.addEntity(anyString(), anyString(), eq("org1"), anyMap())).thenReturn(RestStatus.CREATED);

        SBApiResponse response = service.orgProfileUpdate(request);
        assertEquals(HttpStatus.ACCEPTED, response.getResponseCode());
    }

    @Test
    void orgProfileUpdate_addEntityFails_returnsInternalServerError() throws Exception {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.ORG_ID, "org1");
        inner.put(Constants.PROFILE_DETAILS, Collections.singletonMap("key1", "value1"));
        Map<String, Object> request = wrapRequest(inner);

        when(indexerService.readEntity(anyString(), anyString(), eq("org1"))).thenReturn(null);
        when(indexerService.addEntity(anyString(), anyString(), eq("org1"), anyMap())).thenReturn(RestStatus.BAD_REQUEST);

        SBApiResponse response = service.orgProfileUpdate(request);
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void orgProfileUpdate_updateExistingThrows_returnsBadRequest() throws Exception {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.ORG_ID, "org1");
        inner.put(Constants.PROFILE_DETAILS, Collections.singletonMap("key1", "value1"));
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> existing = new HashMap<>();
        existing.put("existingKey", "existingVal");
        when(indexerService.readEntity(anyString(), anyString(), eq("org1"))).thenReturn(existing);
        when(indexerService.updateEntity(anyString(), anyString(), eq("org1"), anyMap()))
                .thenThrow(new RuntimeException("es down"));

        SBApiResponse response = service.orgProfileUpdate(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= orgProfileRead =================

    @Test
    void orgProfileRead_found_returnsOk() throws Exception {
        Map<String, Object> orgProfile = new HashMap<>();
        orgProfile.put("key1", "val1");
        when(indexerService.readEntity(anyString(), anyString(), eq("org1"))).thenReturn(orgProfile);

        SBApiResponse response = service.orgProfileRead("org1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void orgProfileRead_notFound_returnsNotFound() throws Exception {
        when(indexerService.readEntity(anyString(), anyString(), eq("org1"))).thenReturn(null);

        SBApiResponse response = service.orgProfileRead("org1");
        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
    }

    // ================= migrateUser / migrateUserV2 =================

    @Test
    void migrateUser_invalidRequest_returnsBadRequest() {
        Map<String, Object> inner = new HashMap<>();
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse response = service.migrateUser(request, "token", "auth");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void migrateUser_migrateApiFails_returnsFailedStatus() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.CHANNEL, "deptA");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> migrateFail = new HashMap<>();
        migrateFail.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        migrateFail.put(Constants.PARAMS, new HashMap<>());
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(migrateFail);

        SBApiResponse response = service.migrateUser(request, "token", "auth");
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void migrateUserV2_missingTargetOrgId_returnsBadRequest() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse response = service.migrateUserV2(request, "token", "auth");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void migrateUser_success_v1Flow() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.CHANNEL, "deptA");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER, "{}");
        userRecord.put(Constants.ROOT_ORG_ID_LOWER, "root1");
        userRecord.put(Constants.ROOT_ORG_ID, "root1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        Map<String, Object> updateDbOk = new HashMap<>();
        updateDbOk.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(updateDbOk);

        when(userUtilityService.assignRole(eq("root1"), eq("user1"), anyString())).thenReturn(true);

        Map<String, Object> syncOk = new HashMap<>();
        syncOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/sync"), any(), anyMap()))
                .thenReturn(syncOk);

        Map<String, Object> wfOk = new HashMap<>();
        Map<String, Object> wfResult = new HashMap<>();
        wfResult.put(Constants.STATUS, Constants.OK);
        wfOk.put(Constants.RESULT, wfResult);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://wf/pending"), any(), anyMap()))
                .thenReturn(wfOk);

        SBApiResponse response = service.migrateUser(request, "token", "auth");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    // ================= userBasicInfo =================

    @Test
    void userBasicInfo_userDataEmpty_returnsInternalServerError() {
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(new HashMap<>());

        SBApiResponse response = service.userBasicInfo("user1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void userBasicInfo_custodianValuesEmpty_returnsInternalServerError() {
        Map<String, Object> userData = new HashMap<>();
        userData.put(Constants.CHANNEL, "chan1");
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(userData);
        when(dataCacheMgr.getStringFromCache(Constants.CUSTODIAN_ORG_ID)).thenReturn("");
        when(dataCacheMgr.getStringFromCache(Constants.CUSTODIAN_ORG_CHANNEL)).thenReturn("");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.userBasicInfo("user1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void userBasicInfo_custodianMismatch_returnsOkWithDefaultFlag() {
        Map<String, Object> userData = new HashMap<>();
        userData.put(Constants.CHANNEL, "otherChannel");
        userData.put(Constants.ROOT_ORG_ID, "otherOrg");
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(userData);
        when(dataCacheMgr.getStringFromCache(Constants.CUSTODIAN_ORG_ID)).thenReturn("custId1");
        when(dataCacheMgr.getStringFromCache(Constants.CUSTODIAN_ORG_CHANNEL)).thenReturn("custChannel1");

        SBApiResponse response = service.userBasicInfo("user1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<String, Object> responseMap = (Map<String, Object>) response.getResult().get(Constants.RESPONSE);
        assertEquals(false, responseMap.get(Constants.IS_UPDATE_REQUIRED));
    }

    @Test
    void userBasicInfo_exception_returnsInternalServerError() {
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.userBasicInfo("user1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= userAutoComplete / userAdminAutoComplete =================

    @Test
    void userAutoComplete_blankSearchTerm_returnsBadRequest() {
        SBApiResponse response = service.userAutoComplete("");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void userAutoComplete_success() throws Exception {
        SearchHit hit = mock(SearchHit.class);
        Map<String, Object> hitSource = new HashMap<>();
        hitSource.put(Constants.USER_ID, "user1");
        when(hit.getSourceAsMap()).thenReturn(hitSource);

        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());

        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        SBApiResponse response = service.userAutoComplete("user");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void userAutoComplete_exception_returnsInternalServerError() throws Exception {
        when(indexerService.getEsResult(anyString(), anyString(), any(), any()))
                .thenThrow(new RuntimeException("es down"));

        SBApiResponse response = service.userAutoComplete("user");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void userAdminAutoComplete_missingParams_returnsBadRequest() {
        SBApiResponse response = service.userAdminAutoComplete("", "");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void userAdminAutoComplete_success() throws Exception {
        SearchHit hit = mock(SearchHit.class);
        Map<String, Object> hitSource = new HashMap<>();
        hitSource.put(Constants.USER_ID, "user1");
        when(hit.getSourceAsMap()).thenReturn(hitSource);

        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());

        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        SBApiResponse response = service.userAdminAutoComplete("user", "root1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ================= userBasicProfileUpdate =================

    @Test
    void userBasicProfileUpdate_blankToken_returnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("");
        SBApiResponse response = service.userBasicProfileUpdate(new HashMap<>(), "token");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
    }

    @Test
    void userBasicProfileUpdate_invalidPayload_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        SBApiResponse response = service.userBasicProfileUpdate(new HashMap<>(), "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void userBasicProfileUpdate_success_withExistingOrg() {
        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.GROUP, "group1");
        inner.put(Constants.CHANNEL, "deptA");
        inner.put(Constants.MAP_ID, "map1");
        inner.put(Constants.ORGANIZATION_TYPE, "type1");
        inner.put(Constants.ORGANIZATION_SUB_TYPE, "subtype1");
        inner.put(Constants.SB_ORG_ID, "org1");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(migrateOk);

        Map<String, Object> existingProfile = new HashMap<>();
        existingProfile.put("placeholderKey", "placeholderVal");
        Map<String, Object> userReadResponse = new HashMap<>();
        userReadResponse.put(Constants.PROFILE_DETAILS, existingProfile);
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(userReadResponse);
        when(userUtilityService.validateGroup("group1")).thenReturn(true);

        Map<String, Object> updateOk = new HashMap<>();
        updateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(updateOk);

        Map<String, Object> assignOk = new HashMap<>();
        assignOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignRole"), any(), anyMap()))
                .thenReturn(assignOk);

        SBApiResponse response = service.userBasicProfileUpdate(request, "token");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    // ================= userSignup =================

    @Test
    void userSignup_invalidRequest_returnsBadRequest() {
        SBApiResponse response = service.userSignup(new HashMap<>());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void userSignup_signupApiFails_returnsBadRequest() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.FIRSTNAME, "John");
        inner.put(Constants.EMAIL, "john@test.com");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> signupFail = new HashMap<>();
        signupFail.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/signup"), any(), anyMap()))
                .thenReturn(signupFail);

        SBApiResponse response = service.userSignup(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void userSignup_userReadReturnsEmpty_returnsBadRequest() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.FIRSTNAME, "John");
        inner.put(Constants.EMAIL, "john@test.com");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> signupOk = new HashMap<>();
        signupOk.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.USER_ID, "user1");
        signupOk.put(Constants.RESULT, result);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/signup"), any(), anyMap()))
                .thenReturn(signupOk);
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.userSignup(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void userSignup_success_withPhoneAndGroupAndPosition() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.FIRSTNAME, "John");
        inner.put(Constants.EMAIL, "john@test.com");
        inner.put(Constants.PHONE, "9876543210");
        Map<String, Object> request = wrapRequest(inner);
        request.put(Constants.POSITION, "Manager");
        request.put(Constants.GROUP, "group1");

        Map<String, Object> signupOk = new HashMap<>();
        signupOk.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.USER_ID, "user1");
        signupOk.put(Constants.RESULT, result);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/signup"), any(), anyMap()))
                .thenReturn(signupOk);

        Map<String, Object> userData = new HashMap<>();
        userData.put(Constants.USER_NAME, "john");
        userData.put(Constants.ROOT_ORG_ID, "org1");
        userData.put(Constants.CHANNEL, "deptA");
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(userData);
        when(userUtilityService.validateGroup("group1")).thenReturn(true);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        Map<String, Object> assignOk = new HashMap<>();
        assignOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignPublicRole"), any(), anyMap()))
                .thenReturn(assignOk);

        SBApiResponse response = service.userSignup(request);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals("user1", response.getResult().get(Constants.USER_ID));
    }

    @Test
    void userSignup_success_parichayUpdateFails_returnsBadRequest() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.FIRSTNAME, "John");
        inner.put(Constants.EMAIL, "john@test.com");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> signupOk = new HashMap<>();
        signupOk.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.USER_ID, "user1");
        signupOk.put(Constants.RESULT, result);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/signup"), any(), anyMap()))
                .thenReturn(signupOk);

        Map<String, Object> userData = new HashMap<>();
        userData.put(Constants.USER_NAME, "john");
        userData.put(Constants.ROOT_ORG_ID, "org1");
        userData.put(Constants.CHANNEL, "deptA");
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(userData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchFailResponse("CLIENT_ERROR", "update failed"));

        SBApiResponse response = service.userSignup(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void userSignup_signupThrowsException_returnsBadRequest() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.FIRSTNAME, "John");
        inner.put(Constants.EMAIL, "john@test.com");
        Map<String, Object> request = wrapRequest(inner);

        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/signup"), any(), anyMap()))
                .thenThrow(new RuntimeException("downstream error"));

        SBApiResponse response = service.userSignup(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= bulkUpload / bulkUploadV2 =================

    @Test
    void bulkUpload_fileInProcessing_returnsTooManyRequests() {
        List<Map<String, Object>> mdoList = new ArrayList<>();
        Map<String, Object> entry = new HashMap<>();
        entry.put(Constants.STATUS, "IN-PROGRESS");
        mdoList.add(entry);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap(), anyList())).thenReturn(mdoList);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUpload(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response.getResponseCode());
    }

    @Test
    void bulkUpload_uploadFails_returnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse failedUpload = new SBApiResponse();
        failedUpload.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failedUpload.getParams().setErrmsg("storage down");
        when(storageService.uploadFile(any(), anyString())).thenReturn(failedUpload);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUpload(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void bulkUpload_success() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.csv");
        successUpload.getResult().put(Constants.URL, "http://storage/data.csv");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(eq(Constants.DATABASE), eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap()))
                .thenReturn(insertResponse);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUpload(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void bulkUploadV2_csvParseFailure_returnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap(), anyList())).thenReturn(new ArrayList<>());

        MockMultipartFile file = mock(MockMultipartFile.class);
        when(file.getInputStream()).thenThrow(new java.io.IOException("stream error"));

        SBApiResponse response = service.bulkUploadV2(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void bulkUploadV2_success() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.csv");
        successUpload.getResult().put(Constants.URL, "http://storage/data.csv");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(eq(Constants.DATABASE), eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap()))
                .thenReturn(insertResponse);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv",
                "col1,col2\nval1,val2".getBytes(StandardCharsetsUtf8()));
        SBApiResponse response = service.bulkUploadV2(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    private java.nio.charset.Charset StandardCharsetsUtf8() {
        return java.nio.charset.StandardCharsets.UTF_8;
    }

    // ================= getBulkUploadDetails =================

    @Test
    void getBulkUploadDetails_success() {
        List<Map<String, Object>> list = new ArrayList<>();
        list.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.TABLE_USER_BULK_UPLOAD),
                anyMap(), anyList())).thenReturn(list);

        SBApiResponse response = service.getBulkUploadDetails("org1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBulkUploadDetails_exception_returnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db error"));

        SBApiResponse response = service.getBulkUploadDetails("org1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ================= getUserEnrollmentReport =================

    @Test
    void getUserEnrollmentReport_noRecords_returnsDefaultResponse() {
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD_COURSES),
                eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.getUserEnrollmentReport();
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void getUserEnrollmentReport_exception_returnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db error"));

        SBApiResponse response = service.getUserEnrollmentReport();
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void getUserEnrollmentReport_success_withAllStatusesAndMissingInfo() {
        List<Map<String, Object>> enrolmentRecords = new ArrayList<>();

        Map<String, Integer> contentStatus = new HashMap<>();
        contentStatus.put("do_1", 2);

        Map<String, Object> enrolled = new HashMap<>();
        enrolled.put(Constants.USER_ID, "user1");
        enrolled.put(Constants.COURSE_ID, "course1");
        enrolled.put(Constants.BATCH_ID, "batch1");
        enrolled.put(Constants.STATUS, 0);
        enrolmentRecords.add(enrolled);

        Map<String, Object> inProgress = new HashMap<>();
        inProgress.put(Constants.USER_ID, "user1");
        inProgress.put(Constants.COURSE_ID, "course1");
        inProgress.put(Constants.BATCH_ID, "batch2");
        inProgress.put(Constants.STATUS, 1);
        inProgress.put(Constants.CONTENT_STATUS, contentStatus);
        enrolmentRecords.add(inProgress);

        Map<String, Object> completed = new HashMap<>();
        completed.put(Constants.USER_ID, "user1");
        completed.put(Constants.COURSE_ID, "course1");
        completed.put(Constants.BATCH_ID, "batch3");
        completed.put(Constants.STATUS, 2);
        completed.put(Constants.CONTENT_STATUS, contentStatus);
        enrolmentRecords.add(completed);

        Map<String, Object> unknownStatus = new HashMap<>();
        unknownStatus.put(Constants.USER_ID, "user1");
        unknownStatus.put(Constants.COURSE_ID, "course1");
        unknownStatus.put(Constants.BATCH_ID, "batch4");
        unknownStatus.put(Constants.STATUS, 9);
        enrolmentRecords.add(unknownStatus);

        Map<String, Object> missingUser = new HashMap<>();
        missingUser.put(Constants.USER_ID, "userMissing");
        missingUser.put(Constants.COURSE_ID, "course1");
        missingUser.put(Constants.BATCH_ID, "batch5");
        missingUser.put(Constants.STATUS, 0);
        enrolmentRecords.add(missingUser);

        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD_COURSES),
                eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList())).thenReturn(enrolmentRecords);

        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.USER_ID, "user1");
            info.put(Constants.ROOT_ORG_ID, "org1");
            info.put(Constants.CHANNEL, "deptA");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> courseInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.LEAF_NODES_COUNT, "2");
            info.put(Constants.COURSE_ORG_ID, "org1");
            courseInfoMap.put("course1", info);
            return null;
        }).when(contentService).getLiveContentDetails(anyList(), anyList(), anyMap());

        SBApiResponse response = service.getUserEnrollmentReport();
        assertEquals(HttpStatus.OK, response.getResponseCode());
        org.mockito.Mockito.verify(reportService).generateUserEnrolmentReport(anyMap(), anyList(), eq(response));
    }

    // ================= getUserReport =================

    @Test
    void getUserReport_success_singlePage() throws Exception {
        when(serverConfig.getEsUserReportIncludeFields()).thenReturn(new String[]{"firstname"});

        SearchHits searchHits = mock(SearchHits.class);
        SearchHit hit = mock(SearchHit.class);
        Map<String, Object> source = new HashMap<>();
        source.put(Constants.USER_ID, "user1");
        source.put(Constants.FIRSTNAME, "John");
        source.put(Constants.ROOT_ORG_ID, "org1");
        source.put(Constants.CHANNEL, "deptA");
        source.put(Constants.ROLES, new ArrayList<Map<String, Object>>());
        when(hit.getSourceAsMap()).thenReturn(source);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        when(searchHits.getTotalHits()).thenReturn(1L);

        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        Workbook wb = mock(Workbook.class);
        when(reportService.createReportWorkbook(anyList())).thenReturn(wb);
        when(reportService.appendData(any(), anyList(), anyMap())).thenReturn(wb);

        SBApiResponse response = service.getUserReport();
        assertEquals(HttpStatus.OK, response.getResponseCode());
        org.mockito.Mockito.verify(reportService).completeReportWorkbook(eq(wb), eq(response));
        org.mockito.Mockito.verify(wb).close();
    }

    @Test
    void getUserReport_exception_returnsInternalServerError() throws Exception {
        when(serverConfig.getEsUserReportIncludeFields()).thenReturn(new String[]{"firstname"});
        when(indexerService.getEsResult(anyString(), anyString(), any(), any()))
                .thenThrow(new RuntimeException("es down"));

        SBApiResponse response = service.getUserReport();
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= downloadFile =================

    @Test
    void downloadFile_missingLocalFile_returnsInternalServerError() {
        when(storageService.downloadFile(anyString())).thenReturn(new SBApiResponse());

        ResponseEntity<org.springframework.core.io.Resource> response =
                service.downloadFile("nonexistent-file-" + System.nanoTime() + ".txt");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ================= profileMDOAdminUpdate =================

    @Test
    void profileMDOAdminUpdate_missingUserIdOrProfileDetails_returnsBadRequest() throws Exception {
        Map<String, Object> inner = new HashMap<>();
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void profileMDOAdminUpdate_invalidProfilePreference_returnsBadRequest() throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFILE_PREFERENCE, 999);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers"))
                .thenReturn(Collections.singletonList(Constants.PROFILE_PREFERENCE));
        when(serverConfig.getProfilePreferenceValue()).thenReturn("1,2,3");

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains(Constants.INVALID_PROFILE_PREFERENCE_VALUE));
    }

    @Test
    void profileMDOAdminUpdate_success_simpleStringField() throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.ABOUT_ME, "updated about me");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers"))
                .thenReturn(Collections.singletonList(Constants.ABOUT_ME));

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        Map<String, Object> updateOk = new HashMap<>();
        updateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(updateOk);

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    // ================= profileExternalSystemUpdate =================

    @Test
    void profileExternalSystemUpdate_missingParams_returnsBadRequest() {
        SBApiResponse response = service.profileExternalSystemUpdate(wrapRequest(new HashMap<>()), "authToken");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void profileExternalSystemUpdate_userNotFound_returnsNotFound() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.EMAIL, "test@test.com");
        inner.put(Constants.EXTERNAL_SYSTEM, "sys1");
        inner.put(Constants.EXTERNAL_SYSTEM_ID, "id1");
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("authToken")).thenReturn("admin1");
        when(userUtilityService.getUsersDataFromLookup(eq("test@test.com"), eq("authToken"))).thenReturn(null);

        SBApiResponse response = service.profileExternalSystemUpdate(request, "authToken");
        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
    }

    @Test
    void profileExternalSystemUpdate_success() throws Exception {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.EMAIL, "test@test.com");
        inner.put(Constants.EXTERNAL_SYSTEM, "sys1");
        inner.put(Constants.EXTERNAL_SYSTEM_ID, "id1");
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("authToken")).thenReturn("admin1");
        Map<String, Object> lookupInfo = new HashMap<>();
        lookupInfo.put(Constants.ID, "user1");
        when(userUtilityService.getUsersDataFromLookup(eq("test@test.com"), eq("authToken"))).thenReturn(lookupInfo);

        Map<String, Map<String, String>> userInfoMap = new HashMap<>();
        Map<String, String> userInfo = new HashMap<>();
        userInfo.put(Constants.PROFILE_DETAILS_LOWER, "{}");
        userInfoMap.put("user1", userInfo);
        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> map = invocation.getArgument(2);
            map.putAll(userInfoMap);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        Map<String, Object> updateResp = new HashMap<>();
        updateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(updateResp);

        Map<String, Object> syncOk = new HashMap<>();
        syncOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/sync"), any(), anyMap()))
                .thenReturn(syncOk);

        SBApiResponse response = service.profileExternalSystemUpdate(request, "authToken");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    // ================= profileUpdateV2 =================

    @Test
    void profileUpdateV2_invalidContextToken_returnsBadRequest() throws Exception {
        Map<String, String> claims = new HashMap<>();
        claims.put("otherKey", "value"); // no contextType -> validateToken returns ERROR
        String token = buildToken(claims);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.CONTEXT_TOKEN, token);
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse response = service.profileUpdateV2(request, "userToken", "authToken", "root1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void profileUpdateV2_malformedToken_returnsInternalServerError() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.CONTEXT_TOKEN, "not-a-valid-token");
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse response = service.profileUpdateV2(request, "userToken", "authToken", "root1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void profileUpdateV2_validContextToken_delegatesToProfileUpdate() throws Exception {
        Map<String, String> claims = new HashMap<>();
        claims.put(Constants.CONTEXT_TYPE, "value1");
        String token = buildToken(claims);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.CONTEXT_TOKEN, token);
        // Missing userId/profileDetails -> delegated profileUpdate should return BAD_REQUEST via validateRequest
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse response = service.profileUpdateV2(request, "userToken", "authToken", "root1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ================= profileUpdateV3 =================

    @Test
    void profileUpdateV3_blankUserIdFromToken_returnsAsIs() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq("userToken"), any(SBApiResponse.class)))
                .thenReturn("");

        SBApiResponse response = service.profileUpdateV3(wrapRequest(new HashMap<>()), "userToken", "authToken", "root1");
        assertNotNull(response);
    }

    @Test
    void profileUpdateV3_invalidRequest_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq("userToken"), any(SBApiResponse.class)))
                .thenReturn("user1");

        SBApiResponse response = service.profileUpdateV3(wrapRequest(new HashMap<>()), "userToken", "authToken", "root1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void profileUpdateV3_otpValidationFails_returnsAsIs() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq("userToken"), any(SBApiResponse.class)))
                .thenReturn("user1");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, new HashMap<>());

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        org.mockito.Mockito.when(otpValidator.validateOTPForPersonalDetails(anyMap(), anyMap(), any(SBApiResponse.class), anyString()))
                .thenAnswer(invocation -> {
                    SBApiResponse resp = invocation.getArgument(2);
                    resp.setResponseCode(HttpStatus.BAD_REQUEST);
                    resp.getParams().setStatus(Constants.FAILED);
                    resp.getParams().setErrmsg("Invalid OTP");
                    return false;
                });

        SBApiResponse response = service.profileUpdateV3(request, "userToken", "authToken", "root1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid OTP", response.getParams().getErrmsg());
    }

    @Test
    void profileUpdateV3_success_delegatesToProfileUpdate() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq("userToken"), any(SBApiResponse.class)))
                .thenReturn("user1");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.FIRSTNAME, "NewFirstName");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(otpValidator.validateOTPForPersonalDetails(anyMap(), anyMap(), any(SBApiResponse.class), anyString()))
                .thenReturn(true);

        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY)).thenReturn(new ArrayList<>());

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.CHANNEL, "someDept");
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileUpdateV3(request, "userToken", "authToken", "root1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    // ================= bulkUploadBySuperAdmin =================

    @Test
    void bulkUploadBySuperAdmin_orgNotFound_returnsError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_ORGANIZATION), anyMap(), eq(null), eq(1))).thenReturn(new ArrayList<>());

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUploadBySuperAdmin(file, "org1", "user1", "authToken", "childOrg1", "childChannel1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadBySuperAdmin_exception_returnsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null), anyInt()))
                .thenThrow(new RuntimeException("db error"));

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUploadBySuperAdmin(file, "org1", "user1", "authToken", "childOrg1", "childChannel1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }
}
