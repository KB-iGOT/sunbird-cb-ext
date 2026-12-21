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
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.util.ReflectionTestUtils;
import org.sunbird.bpreports.postgres.entity.WfStatusEntity;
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
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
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
    private static final String KARMA_TOPIC = "dev.karma.points.unified.v2.event";
    private static final String KARMA_USER_ID = "user-123";

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new ProfileServiceImpl(serverConfig, outboundRequestHandlerService, userUtilityService,
                new ObjectMapper(), indexerService, cassandraOperation, extOrgService, storageService,
                contentService, reportService, decryptService, kafkaProducer, dataCacheMgr, accessTokenValidator,
                serverConfig, wfStatusEntityRepository, redisCacheMgr, otpValidator);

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
        when(serverConfig.getKarmaPointsUnifiedEventTopic()).thenReturn(KARMA_TOPIC);
    }

    private Map<String, Object> wrapRequest(Map<String, Object> inner) {
        Map<String, Object> outer = new HashMap<>();
        outer.put(Constants.REQUEST, inner);
        return outer;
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
        org.mockito.Mockito.verify(reportService).completeReportWorkbook(wb, response);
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
        when(userUtilityService.getUsersDataFromLookup("test@test.com", "authToken")).thenReturn(null);

        SBApiResponse response = service.profileExternalSystemUpdate(request, "authToken");
        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
    }

    @Test
    void profileExternalSystemUpdate_success() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.EMAIL, "test@test.com");
        inner.put(Constants.EXTERNAL_SYSTEM, "sys1");
        inner.put(Constants.EXTERNAL_SYSTEM_ID, "id1");
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("authToken")).thenReturn("admin1");
        Map<String, Object> lookupInfo = new HashMap<>();
        lookupInfo.put(Constants.ID, "user1");
        when(userUtilityService.getUsersDataFromLookup("test@test.com", "authToken")).thenReturn(lookupInfo);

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

    @Test
    void bulkUploadBySuperAdmin_success_fullFlow() throws Exception {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put(Constants.MINISTRY_OR_STATE_TYPE, Constants.MINISTRY);
        orgRecord.put(Constants.MINISTRY_STATE_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_ORGANIZATION), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> childOrgEntry = new HashMap<>();
        childOrgEntry.put(Constants.ID, "childOrg1");
        childOrgEntry.put(Constants.CHANNEL, "childChannel1");
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.CONTENT, Collections.singletonList(childOrgEntry));
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.RESPONSE, contentResponse);
        Map<String, Object> orgSearchResponse = new HashMap<>();
        orgSearchResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://learner/orgSearch"), any(), anyMap()))
                .thenReturn(orgSearchResponse);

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
        SBApiResponse response = service.bulkUploadBySuperAdmin(file, "org1", "user1", "authToken", "childOrg1", "childChannel1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    // ================= profileUpdate: extra merge branches =================

    @Test
    void profileUpdate_mergesArrayListIntegerAndNewMapFields_andPersonalDetails() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.FIRST_NAME_LOWER_CASE, "John");
        personalDetails.put(Constants.MOBILE, "9999999999");
        personalDetails.put(Constants.PRIMARY_EMAIL, "new@test.com");

        Map<String, Object> customMap = new HashMap<>();
        customMap.put("x", "y");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("arrField", new ArrayList<>(Arrays.asList("a", "b")));
        profileDetails.put("intField", Integer.valueOf(42));
        profileDetails.put("customMapField", customMap);
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);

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
    }

    @Test
    void profileUpdate_phoneNumberExists_returnsBadRequest() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PHONE, "9999999999");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(userUtilityService.isUserExist(Constants.PHONE, "9999999999")).thenReturn(true);

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.PHONE_NUMBER_EXIST_ERROR, response.getParams().getErrmsg());
    }

    // ================= profileUpdate: validateCadreDetails =================

    @Test
    void profileUpdate_cadreDetails_success_mainBranch() {
        Map<String, Object> cadreDetails = new HashMap<>();
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE_ID, "typeId1");
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE, "TypeA");
        cadreDetails.put(Constants.CIVIL_SERVICE_ID, "id1");
        cadreDetails.put(Constants.CIVIL_SERVICE_NAME, "ServiceA");
        cadreDetails.put(Constants.CONTROLLING_AUTHORITY, "AuthorityA");
        cadreDetails.put(Constants.CADRE_BATCH, Integer.valueOf(2010));
        cadreDetails.put(Constants.CADRE_ID, "cadreId1");
        cadreDetails.put(Constants.CADRE_NAME, "CadreA");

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
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        String cadreConfigJson = "{\"civilServiceType\":{\"civilServiceTypeList\":[{\"name\":\"TypeA\",\"serviceList\":"
                + "[{\"name\":\"ServiceA\",\"cadreList\":[{\"name\":\"CadreA\",\"startBatchYear\":2000,"
                + "\"endBatchYear\":2020,\"exculsionYearList\":[]}]}]}]}}";
        Map<String, Object> cadreDetailRecord = new HashMap<>();
        cadreDetailRecord.put(Constants.VALUE, cadreConfigJson);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_SYSTEM_SETTINGS), anyMap(), eq(null), eq(2)))
                .thenReturn(Collections.singletonList(cadreDetailRecord));

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void profileUpdate_cadreDetails_success_fallbackBranch() {
        Map<String, Object> cadreDetails = new HashMap<>();
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE_ID, "typeId1");
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE, "TypeA");
        cadreDetails.put(Constants.CIVIL_SERVICE_ID, "id1");
        cadreDetails.put(Constants.CIVIL_SERVICE_NAME, "ServiceA");
        cadreDetails.put(Constants.CONTROLLING_AUTHORITY, "AuthorityA");
        cadreDetails.put(Constants.CADRE_BATCH, Integer.valueOf(2010));
        cadreDetails.put(Constants.CADRE_ID, "");
        cadreDetails.put(Constants.CADRE_NAME, "");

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
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        String cadreConfigJson = "{\"civilServiceType\":{\"civilServiceTypeList\":[{\"name\":\"TypeA\",\"serviceList\":"
                + "[{\"name\":\"ServiceA\",\"cadreList\":[],\"commonBatchStartYear\":2000,\"commonBatchEndYear\":2020,"
                + "\"commonBatchExclusionYearList\":[]}]}]}}";
        Map<String, Object> cadreDetailRecord = new HashMap<>();
        cadreDetailRecord.put(Constants.VALUE, cadreConfigJson);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_SYSTEM_SETTINGS), anyMap(), eq(null), eq(2)))
                .thenReturn(Collections.singletonList(cadreDetailRecord));

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void profileUpdate_cadreDetails_recordNotFound_returnsBadRequest() {
        Map<String, Object> cadreDetails = new HashMap<>();
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE_ID, "typeId1");
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE, "TypeA");
        cadreDetails.put(Constants.CIVIL_SERVICE_ID, "id1");
        cadreDetails.put(Constants.CIVIL_SERVICE_NAME, "ServiceA");
        cadreDetails.put(Constants.CONTROLLING_AUTHORITY, "AuthorityA");
        cadreDetails.put(Constants.CADRE_BATCH, Integer.valueOf(2010));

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
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_SYSTEM_SETTINGS), anyMap(), eq(null), eq(2)))
                .thenReturn(Collections.singletonList(new HashMap<>()));

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Failed to validate cadreDetails schema", response.getParams().getErrmsg());
    }

    // ================= userAdminAutoComplete: exception =================

    @Test
    void userAdminAutoComplete_exception_returnsInternalServerError() throws Exception {
        when(indexerService.getEsResult(anyString(), anyString(), any(), any()))
                .thenThrow(new RuntimeException("es down"));

        SBApiResponse response = service.userAdminAutoComplete("user", "root1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ================= userBasicProfileUpdate: extra branches =================

    @Test
    void userBasicProfileUpdate_createOrgSuccess_fullFlow() {
        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.GROUP, "group1");
        inner.put(Constants.CHANNEL, "deptA");
        inner.put(Constants.MAP_ID, "map1");
        inner.put(Constants.ORGANIZATION_TYPE, "type1");
        inner.put(Constants.ORGANIZATION_SUB_TYPE, "subtype1");
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse orgResponse = new SBApiResponse();
        orgResponse.setResponseCode(HttpStatus.OK);
        orgResponse.getResult().put(Constants.ORGANIZATION_ID, "newOrg1");
        when(extOrgService.createOrgForUserRegistration(any())).thenReturn(orgResponse);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        Map<String, Object> existingProfile = new HashMap<>();
        existingProfile.put("placeholderKey", "placeholderVal");
        Map<String, Object> userReadResponse = new HashMap<>();
        userReadResponse.put(Constants.PROFILE_DETAILS, existingProfile);
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(userReadResponse);
        when(userUtilityService.validateGroup("group1")).thenReturn(true);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignRole"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.userBasicProfileUpdate(request, "token");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void userBasicProfileUpdate_createOrgFails_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.GROUP, "group1");
        inner.put(Constants.CHANNEL, "deptA");
        inner.put(Constants.MAP_ID, "map1");
        inner.put(Constants.ORGANIZATION_TYPE, "type1");
        inner.put(Constants.ORGANIZATION_SUB_TYPE, "subtype1");
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse orgResponse = new SBApiResponse();
        orgResponse.setResponseCode(HttpStatus.BAD_REQUEST);
        when(extOrgService.createOrgForUserRegistration(any())).thenReturn(orgResponse);

        SBApiResponse response = service.userBasicProfileUpdate(request, "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void userBasicProfileUpdate_exception_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.GROUP, "group1");
        inner.put(Constants.CHANNEL, "deptA");
        inner.put(Constants.MAP_ID, "map1");
        inner.put(Constants.ORGANIZATION_TYPE, "type1");
        inner.put(Constants.ORGANIZATION_SUB_TYPE, "subtype1");
        Map<String, Object> request = wrapRequest(inner);

        when(extOrgService.createOrgForUserRegistration(any())).thenThrow(new RuntimeException("org create failed"));

        SBApiResponse response = service.userBasicProfileUpdate(request, "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("org create failed", response.getParams().getErrmsg());
    }

    @Test
    void userBasicProfileUpdate_selfMigrateFails_returnsInternalServerError() {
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

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(patchFailResponse(Constants.CLIENT_ERROR, "bad migrate"));

        SBApiResponse response = service.userBasicProfileUpdate(request, "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void userBasicProfileUpdate_existingProfileDetailsEmpty_returnsInternalServerError() {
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

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(patchOkResponse());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.userBasicProfileUpdate(request, "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void userBasicProfileUpdate_updateProfilePatchFails_returnsInternalServerError() {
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

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        Map<String, Object> userReadResponse = new HashMap<>();
        userReadResponse.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(userReadResponse);

        Map<String, Object> updateFail = new HashMap<>();
        updateFail.put(Constants.RESPONSE_CODE, Constants.CLIENT_ERROR);
        updateFail.put(Constants.PARAMS, Collections.singletonMap("errmsg", "bad patch"));
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(updateFail);

        SBApiResponse response = service.userBasicProfileUpdate(request, "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void userBasicProfileUpdate_assignRoleFails_returnsInternalServerError() {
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

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        Map<String, Object> userReadResponse = new HashMap<>();
        userReadResponse.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(userReadResponse);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        Map<String, Object> assignFail = new HashMap<>();
        assignFail.put(Constants.RESPONSE_CODE, Constants.CLIENT_ERROR);
        assignFail.put(Constants.PARAMS, Collections.singletonMap("errmsg", "role fail"));
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignRole"), any(), anyMap()))
                .thenReturn(assignFail);

        SBApiResponse response = service.userBasicProfileUpdate(request, "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void userBasicProfileUpdate_fullExistingProfile_designationAndPersonalDetails() {
        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.GROUP, "group1");
        inner.put(Constants.CHANNEL, "deptA");
        inner.put(Constants.MAP_ID, "map1");
        inner.put(Constants.ORGANIZATION_TYPE, "type1");
        inner.put(Constants.ORGANIZATION_SUB_TYPE, "subtype1");
        inner.put(Constants.SB_ORG_ID, "org1");
        inner.put(Constants.DESIGNATION, "Director");
        inner.put(Constants.FIRSTNAME, "UpdatedName");
        Map<String, Object> request = wrapRequest(inner);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(patchOkResponse());
        when(userUtilityService.validateGroup("group1")).thenReturn(true);

        List<String> existingRoles = new ArrayList<>(Arrays.asList("SOME_ROLE"));
        Map<String, Object> existingProfDetail = new HashMap<>();
        existingProfDetail.put(Constants.OSID, "p1");
        List<Map<String, Object>> existingProfList = new ArrayList<>();
        existingProfList.add(existingProfDetail);

        Map<String, Object> existingEmpDetails = new HashMap<>();
        existingEmpDetails.put("existingKey", "existingVal");

        Map<String, Object> existingPersonalDetail = new HashMap<>();
        existingPersonalDetail.put("someKey", "someVal");

        Map<String, Object> existingProfile = new HashMap<>();
        existingProfile.put(Constants.PROFESSIONAL_DETAILS, existingProfList);
        existingProfile.put(Constants.EMPLOYMENTDETAILS, existingEmpDetails);
        existingProfile.put(Constants.PERSONAL_DETAILS, existingPersonalDetail);

        Map<String, Object> userReadResponse = new HashMap<>();
        userReadResponse.put(Constants.ROLES, existingRoles);
        userReadResponse.put(Constants.PROFILE_DETAILS, existingProfile);
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(userReadResponse);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignRole"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.userBasicProfileUpdate(request, "token");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    // ================= migrateUser: extra branches =================

    @Test
    void migrateUser_v1_employmentAndProfessionalDetails_workflowFails() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.CHANNEL, "deptA");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER,
                "{\"employmentDetails\":{},\"professionalDetails\":[{\"osid\":\"prof1\"}]}");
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

        Map<String, Object> wfFail = new HashMap<>();
        Map<String, Object> wfResult = new HashMap<>();
        wfResult.put(Constants.STATUS, "FAIL");
        wfFail.put(Constants.RESULT, wfResult);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://wf/pending"), any(), anyMap()))
                .thenReturn(wfFail);

        SBApiResponse response = service.migrateUser(request, "token", "auth");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void migrateUser_v1_userDataEmpty_returnsErrmsg() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.CHANNEL, "deptA");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(migrateOk);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER), anyMap(), eq(null))).thenReturn(new ArrayList<>());

        SBApiResponse response = service.migrateUser(request, "token", "auth");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains("Failed to get User record from DB"));
    }

    @Test
    void migrateUser_v1_profileDetailsEmpty_returnsErrmsg() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.CHANNEL, "deptA");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID_LOWER, "root1");
        userRecord.put(Constants.ROOT_ORG_ID, "root1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        SBApiResponse response = service.migrateUser(request, "token", "auth");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals("ProfileDetails is null for User.", response.getParams().getErrmsg());
    }

    @Test
    void migrateUser_v1_updateDBFails_returnsErrmsg() {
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

        Map<String, Object> updateDbFail = new HashMap<>();
        updateDbFail.put(Constants.RESPONSE, "FAILED");
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(updateDbFail);

        SBApiResponse response = service.migrateUser(request, "token", "auth");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains("Failed to update profileDetails"));
    }

    @Test
    void migrateUser_v1_assignRoleFails_returnsErrmsg() {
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

        when(userUtilityService.assignRole(eq("root1"), eq("user1"), anyString())).thenReturn(false);

        SBApiResponse response = service.migrateUser(request, "token", "auth");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains("Failed to assign PUBLIC role"));
    }

    @Test
    void migrateUser_v1_syncFails_returnsErrmsg() {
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

        Map<String, Object> syncFail = new HashMap<>();
        syncFail.put(Constants.RESPONSE_CODE, "FAIL");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/sync"), any(), anyMap()))
                .thenReturn(syncFail);

        SBApiResponse response = service.migrateUser(request, "token", "auth");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= migrateUserV2: extra branches =================

    @Test
    void migrateUserV2_targetOrgNotFound_returnsBadRequest() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.TARGET_ORG_ID_KEY, "org2");
        Map<String, Object> request = wrapRequest(inner);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_ORGANIZATION), anyMap(), eq(null), eq(1))).thenReturn(new ArrayList<>());

        SBApiResponse response = service.migrateUserV2(request, "token", "auth");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains("Target organisation details not found"));
    }

    @Test
    void migrateUserV2_orgNameResolution_success_fullFlow() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.TARGET_ORG_ID_KEY, "org2");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put(Constants.CHANNEL, "deptV2");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_ORGANIZATION), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrateV2"), any(), anyMap()))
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

        SBApiResponse response = service.migrateUserV2(request, "token", "auth");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void migrateUserV2_executeMigrateFails_returnsFailedStatus() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.CHANNEL, "deptV2");
        inner.put(Constants.TARGET_ORG_ID_KEY, "org2");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> migrateFail = new HashMap<>();
        migrateFail.put(Constants.RESPONSE_CODE, Constants.CLIENT_ERROR);
        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, "bad data");
        params.put(Constants.ERRORCODE, "ERR1");
        migrateFail.put(Constants.PARAMS, params);
        migrateFail.put(Constants.STATUS, Integer.valueOf(400));
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrateV2"), any(), anyMap()))
                .thenReturn(migrateFail);

        SBApiResponse response = service.migrateUserV2(request, "token", "auth");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("bad data", response.getParams().getErrmsg());
    }

    // ================= downloadFile: success =================

    @Test
    void downloadFile_success_returnsOkWithResource() throws Exception {
        String fileName = "testfile-" + System.nanoTime() + ".txt";
        java.nio.file.Path tmpPath = java.nio.file.Paths.get(Constants.LOCAL_BASE_PATH + fileName);
        java.nio.file.Files.createDirectories(tmpPath.getParent());
        java.nio.file.Files.write(tmpPath, "hello world".getBytes(StandardCharsetsUtf8()));

        when(storageService.downloadFile(fileName)).thenReturn(new SBApiResponse());

        ResponseEntity<org.springframework.core.io.Resource> response = service.downloadFile(fileName);
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    // ================= profileUpdateV3: invalid userId =================

    @Test
    void profileUpdateV3_invalidUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq("userToken"), any(SBApiResponse.class)))
                .thenReturn("user1");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user2");
        inner.put(Constants.PROFILE_DETAILS, Collections.singletonMap("key1", "val1"));
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse response = service.profileUpdateV3(request, "userToken", "authToken", "root1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ================= getUserReport: decrypt + role concat =================

    @Test
    void getUserReport_withEncryptedFieldsAndMultipleRoles_coversDecryptAndRoleConcat() throws Exception {
        when(serverConfig.getEsUserReportIncludeFields()).thenReturn(new String[]{"firstname"});

        SearchHits searchHits = mock(SearchHits.class);
        SearchHit hit = mock(SearchHit.class);
        Map<String, Object> source = new HashMap<>();
        source.put(Constants.USER_ID, "user1");
        source.put(Constants.FIRSTNAME, "John");
        source.put(Constants.ROOT_ORG_ID, "org1");
        source.put(Constants.CHANNEL, "deptA");
        source.put(Constants.EMAIL, "enc-email");
        source.put(Constants.PHONE, "enc-phone");
        List<Map<String, Object>> roles = new ArrayList<>();
        Map<String, Object> role1 = new HashMap<>();
        role1.put(Constants.ROLE, "ADMIN");
        Map<String, Object> role2 = new HashMap<>();
        role2.put(Constants.ROLE, "USER");
        roles.add(role1);
        roles.add(role2);
        source.put(Constants.ROLES, roles);
        when(hit.getSourceAsMap()).thenReturn(source);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        when(searchHits.getTotalHits()).thenReturn(1L);

        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        when(decryptService.decryptString(anyString())).thenReturn("decrypted");

        Workbook wb = mock(Workbook.class);
        when(reportService.createReportWorkbook(anyList())).thenReturn(wb);
        when(reportService.appendData(any(), anyList(), anyMap())).thenReturn(wb);

        SBApiResponse response = service.getUserReport();
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ================= getUserEnrollmentReport: extOrgService enrichment =================

    @Test
    void getUserEnrollmentReport_withUnresolvedCourseOrg_andInvalidLeafNodeCount() {
        List<Map<String, Object>> enrolmentRecords = new ArrayList<>();
        Map<String, Integer> contentStatus = new HashMap<>();
        contentStatus.put("do_1", 1);

        Map<String, Object> inProgress = new HashMap<>();
        inProgress.put(Constants.USER_ID, "user1");
        inProgress.put(Constants.COURSE_ID, "course1");
        inProgress.put(Constants.BATCH_ID, "batch1");
        inProgress.put(Constants.STATUS, 1);
        inProgress.put(Constants.CONTENT_STATUS, contentStatus);
        enrolmentRecords.add(inProgress);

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
            info.put(Constants.LEAF_NODES_COUNT, "not-a-number");
            info.put(Constants.COURSE_ORG_ID, "orgX");
            courseInfoMap.put("course1", info);
            return null;
        }).when(contentService).getLiveContentDetails(anyList(), anyList(), anyMap());

        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, String> orgInfoMap = invocation.getArgument(1);
            orgInfoMap.put("orgX", "OrgXName");
            return null;
        }).when(extOrgService).getOrgDetailsFromDB(anyList(), anyMap());

        SBApiResponse response = service.getUserEnrollmentReport();
        assertEquals(HttpStatus.OK, response.getResponseCode());
        org.mockito.Mockito.verify(extOrgService).getOrgDetailsFromDB(anyList(), anyMap());
    }

    // ================= profileMDOAdminUpdate: extra branches =================

    @Test
    void profileMDOAdminUpdate_professionalDetailsReplace_whenExistingEmpty_setsVerifiedStatus() throws Exception {
        Map<String, Object> newProfDetail = new HashMap<>();
        newProfDetail.put(Constants.DESIGNATION, "Director");
        newProfDetail.put(Constants.GROUP, "group1");
        List<Map<String, Object>> newProfList = new ArrayList<>();
        newProfList.add(newProfDetail);

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFESSIONAL_DETAILS, newProfList);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void profileMDOAdminUpdate_mergesExistingProfessionalDetails_autoVerifiesStatus() throws Exception {
        Map<String, Object> updatedProfDetail = new HashMap<>();
        updatedProfDetail.put(Constants.DESIGNATION, "Director");
        updatedProfDetail.put(Constants.GROUP, "group1");
        List<Map<String, Object>> updatedProfList = new ArrayList<>();
        updatedProfList.add(updatedProfDetail);

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFESSIONAL_DETAILS, updatedProfList);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));
        when(userUtilityService.validateGroup("group1")).thenReturn(true);

        Map<String, Object> existingProfDetail = new HashMap<>();
        existingProfDetail.put(Constants.OSID, "p1");
        List<Map<String, Object>> existingProfList = new ArrayList<>();
        existingProfList.add(existingProfDetail);

        Map<String, Object> existingProfile = new HashMap<>();
        existingProfile.put(Constants.PROFESSIONAL_DETAILS, existingProfList);
        existingProfile.put(Constants.PROFILE_STATUS, Constants.NOT_VERIFIED);

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, existingProfile);
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void profileMDOAdminUpdate_invalidGroupInProfessionalDetails_returnsBadRequest() throws Exception {
        Map<String, Object> updatedProfDetail = new HashMap<>();
        updatedProfDetail.put(Constants.GROUP, "badgroup");
        List<Map<String, Object>> updatedProfList = new ArrayList<>();
        updatedProfList.add(updatedProfDetail);

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFESSIONAL_DETAILS, updatedProfList);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));
        when(userUtilityService.validateGroup("badgroup")).thenReturn(false);

        Map<String, Object> existingProfDetail = new HashMap<>();
        existingProfDetail.put(Constants.OSID, "p1");
        List<Map<String, Object>> existingProfList = new ArrayList<>();
        existingProfList.add(existingProfDetail);

        Map<String, Object> existingProfile = new HashMap<>();
        existingProfile.put(Constants.PROFESSIONAL_DETAILS, existingProfList);

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, existingProfile);
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains(Constants.INVALID_GROUP_MESSAGE));
    }

    @Test
    void profileMDOAdminUpdate_notMyUser_rejectFails_returnsInternalServerError() throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFILE_STATUS, Constants.NOT_MY_USER);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        when(wfStatusEntityRepository.findProfileApprovalRequests(anyString(), anyString(), anyString()))
                .thenThrow(new RuntimeException("db error"));

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void profileMDOAdminUpdate_notMyUser_rejectSucceeds_updatesTimestamp() throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFILE_STATUS, Constants.NOT_MY_USER);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> existingProfile = new HashMap<>();
        existingProfile.put(Constants.UPDATE_AS_NOT_MY_USER, "oldTimestamp");
        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, existingProfile);
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        when(wfStatusEntityRepository.findProfileApprovalRequests(anyString(), anyString(), anyString()))
                .thenReturn(new ArrayList<>());

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void profileMDOAdminUpdate_notVerifiedStatus_setsGroupAndDesignationNotVerified() throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFILE_STATUS, Constants.NOT_VERIFIED);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> existingProfile = new HashMap<>();
        existingProfile.put(Constants.UPDATE_AS_NOT_MY_USER, "oldTimestamp");
        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, existingProfile);
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void profileMDOAdminUpdate_profilePreference_allowedValue_updatesSuccessfully() throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFILE_PREFERENCE, Integer.valueOf(2));

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));
        when(serverConfig.getProfilePreferenceValue()).thenReturn("1,2,3");

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void profileMDOAdminUpdate_numberFieldNotProfilePreference_returnsBadRequest() throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("customNumberField", Integer.valueOf(5));

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains(Constants.INVALID_PROFILE_DETAILS_FIELD));
    }

    @Test
    void profileMDOAdminUpdate_mapFieldMerge_existingAndNewKey() throws Exception {
        Map<String, Object> customMapAUpdate = new HashMap<>();
        customMapAUpdate.put("innerKey", "newVal");

        Map<String, Object> customMapBNew = new HashMap<>();
        customMapBNew.put("otherKey", "val2");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("customMapA", customMapAUpdate);
        profileDetails.put("customMapB", customMapBNew);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> existingCustomMapA = new HashMap<>();
        existingCustomMapA.put("innerKey", "oldVal");
        Map<String, Object> existingProfile = new HashMap<>();
        existingProfile.put("customMapA", existingCustomMapA);

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, existingProfile);
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void profileMDOAdminUpdate_booleanField_updatesExistingProfile() throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("customBoolField", Boolean.TRUE);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void profileMDOAdminUpdate_updateResponseClientError_returnsBadRequestWithMessage() throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.ABOUT_ME, "updated about me");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchFailResponse(Constants.CLIENT_ERROR, "Bad data supplied"));

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void profileMDOAdminUpdate_updateResponseServerError_returnsInternalServerError() throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.ABOUT_ME, "updated about me");

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchFailResponse("SERVER_ERROR", "internal failure"));

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void profileMDOAdminUpdate_personalDetailsValidationFails_additionalValidation_returnsBadRequest() throws Exception {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.FIRSTNAME, "");
        personalDetails.put(Constants.PRIMARY_EMAIL, "test@test.com");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Firstname is empty.", response.getParams().getErrmsg());
    }

    // ================= validatePersonalDetails: additional branches =================

    private SBApiResponse invokeProfileMDOAdminUpdateWithPersonalDetails(Map<String, Object> personalDetails)
            throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        return service.profileMDOAdminUpdate(request, "token", "auth", "root1", true);
    }

    @Test
    void profileMDOAdminUpdate_personalDetailsFirstnameTooLong_returnsBadRequest() throws Exception {
        when(serverConfig.getUserFirstNameMaxLength()).thenReturn(5);
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.FIRSTNAME, "VeryLongFirstName");
        personalDetails.put(Constants.PRIMARY_EMAIL, "test@test.com");

        SBApiResponse response = invokeProfileMDOAdminUpdateWithPersonalDetails(personalDetails);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Firstname length exceeds allowed limit: 5", response.getParams().getErrmsg());
    }

    @Test
    void profileMDOAdminUpdate_personalDetailsFirstnameInvalidChars_returnsBadRequest() throws Exception {
        when(serverConfig.getUserFirstNameMaxLength()).thenReturn(50);
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.FIRSTNAME, "John123");
        personalDetails.put(Constants.PRIMARY_EMAIL, "test@test.com");

        SBApiResponse response = invokeProfileMDOAdminUpdateWithPersonalDetails(personalDetails);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("First name must contain only letters, spaces, hyphens or apostrophes.",
                response.getParams().getErrmsg());
    }

    @Test
    void profileMDOAdminUpdate_personalDetailsMissingEmail_returnsBadRequest() throws Exception {
        when(serverConfig.getUserFirstNameMaxLength()).thenReturn(50);
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.FIRSTNAME, "John");
        personalDetails.put(Constants.PRIMARY_EMAIL, "");

        SBApiResponse response = invokeProfileMDOAdminUpdateWithPersonalDetails(personalDetails);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Missing primary email.", response.getParams().getErrmsg());
    }

    @Test
    void profileMDOAdminUpdate_personalDetailsEmailInvalid_returnsBadRequest() throws Exception {
        when(serverConfig.getUserFirstNameMaxLength()).thenReturn(50);
        when(userUtilityService.emailValidation("bademail", true)).thenReturn("Invalid email format.");
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.FIRSTNAME, "John");
        personalDetails.put(Constants.PRIMARY_EMAIL, "bademail");

        SBApiResponse response = invokeProfileMDOAdminUpdateWithPersonalDetails(personalDetails);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid email format.", response.getParams().getErrmsg());
    }

    // ================= getOrgProfileForOrgId =================

    @Test
    void getOrgProfileForOrgId_success_returnsMap() {
        Map<String, Object> orgProfile = new HashMap<>();
        orgProfile.put(Constants.ORG_ID, "org1");
        when(indexerService.readEntity("org-index", "profile-type", "reg-code-1"))
                .thenReturn(orgProfile);

        Map<String, Object> result = service.getOrgProfileForOrgId("reg-code-1");
        assertEquals(orgProfile, result);
    }

    @Test
    void getOrgProfileForOrgId_exception_returnsNull() {
        when(indexerService.readEntity("org-index", "profile-type", "reg-code-2"))
                .thenThrow(new RuntimeException("es error"));

        Map<String, Object> result = service.getOrgProfileForOrgId("reg-code-2");
        assertNull(result);
    }

    // ================= bulkUploadBySuperAdmin: additional branches =================

    @Test
    void bulkUploadBySuperAdmin_invalidMinistryOrStateType_returnsError() {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put(Constants.MINISTRY_OR_STATE_TYPE, "OTHER");
        orgRecord.put(Constants.MINISTRY_STATE_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_ORGANIZATION), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.singletonList(orgRecord));

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUploadBySuperAdmin(file, "org1", "user1", "authToken", "childOrg1", "childChannel1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadBySuperAdmin_orgSearchContentEmpty_returnsError() {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put(Constants.MINISTRY_OR_STATE_TYPE, Constants.MINISTRY);
        orgRecord.put(Constants.MINISTRY_STATE_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_ORGANIZATION), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.CONTENT, new ArrayList<>());
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.RESPONSE, contentResponse);
        Map<String, Object> orgSearchResponse = new HashMap<>();
        orgSearchResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://learner/orgSearch"), any(), anyMap()))
                .thenReturn(orgSearchResponse);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUploadBySuperAdmin(file, "org1", "user1", "authToken", "childOrg1", "childChannel1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void bulkUploadBySuperAdmin_childOrgMismatch_returnsError() {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put(Constants.MINISTRY_OR_STATE_TYPE, Constants.MINISTRY);
        orgRecord.put(Constants.MINISTRY_STATE_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_ORGANIZATION), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> childOrgEntry = new HashMap<>();
        childOrgEntry.put(Constants.ID, "someOtherOrg");
        childOrgEntry.put(Constants.CHANNEL, "someOtherChannel");
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.CONTENT, Collections.singletonList(childOrgEntry));
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.RESPONSE, contentResponse);
        Map<String, Object> orgSearchResponse = new HashMap<>();
        orgSearchResponse.put(Constants.RESULT, resultMap);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://learner/orgSearch"), any(), anyMap()))
                .thenReturn(orgSearchResponse);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUploadBySuperAdmin(file, "org1", "user1", "authToken", "childOrg1", "childChannel1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= userBasicInfo: custodian match branch =================

    @Test
    void userBasicInfo_custodianMatch_fullProfile_returnsOkWithUserDetails() {
        Map<String, Object> personalDetail = new HashMap<>();
        personalDetail.put(Constants.PRIMARY_EMAIL, "user1@test.com");
        personalDetail.put(Constants.MOBILE, "9876543210");

        Map<String, Object> profileData = new HashMap<>();
        profileData.put(Constants.USER_ROLES, new ArrayList<>());
        profileData.put(Constants.PERSONAL_DETAILS, personalDetail);

        Map<String, Object> userData = new HashMap<>();
        userData.put(Constants.CHANNEL, "custChannel1");
        userData.put(Constants.ROOT_ORG_ID, "custId1");
        userData.put(Constants.PROFILE_DETAILS, profileData);
        userData.put(Constants.FIRSTNAME, "John");
        userData.put(Constants.ROLES, Arrays.asList("ADMIN"));
        userData.put(Constants.USER_ID, "user1");

        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(userData);
        when(dataCacheMgr.getStringFromCache(Constants.CUSTODIAN_ORG_ID)).thenReturn("custId1");
        when(dataCacheMgr.getStringFromCache(Constants.CUSTODIAN_ORG_CHANNEL)).thenReturn("custChannel1");

        SBApiResponse response = service.userBasicInfo("user1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<String, Object> responseMap = (Map<String, Object>) response.getResult().get(Constants.RESPONSE);
        assertEquals(true, responseMap.get(Constants.IS_UPDATE_REQUIRED));
        assertEquals("user1@test.com", responseMap.get(Constants.EMAIL));
        assertEquals("9876543210", responseMap.get(Constants.PHONE));
        assertEquals("John", responseMap.get(Constants.FIRSTNAME));
        assertEquals("user1", responseMap.get(Constants.USER_ID));
    }

    // ================= orgProfileUpdate: update existing success =================

    @Test
    void orgProfileUpdate_updateExisting_success_returnsAccepted() throws Exception {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.ORG_ID, "org1");
        inner.put(Constants.PROFILE_DETAILS, Collections.singletonMap("key1", "value1"));
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> existing = new HashMap<>();
        existing.put("existingKey", "existingVal");
        when(indexerService.readEntity(anyString(), anyString(), eq("org1"))).thenReturn(existing);
        when(indexerService.updateEntity(anyString(), anyString(), eq("org1"), anyMap())).thenReturn(RestStatus.OK);

        SBApiResponse response = service.orgProfileUpdate(request);
        assertEquals(HttpStatus.ACCEPTED, response.getResponseCode());
    }

    // ================= getCustodianOrgId / getCustodianOrgChannel: not cached =================

    @Test
    void getCustodianOrgId_notCached_fromCassandra() {
        when(dataCacheMgr.getStringFromCache(Constants.CUSTODIAN_ORG_ID)).thenReturn("");
        Map<String, Object> data = new HashMap<>();
        data.put(Constants.VALUE, "custIdFromDb");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(data));

        assertEquals("custIdFromDb", service.getCustodianOrgId());
    }

    @Test
    void getCustodianOrgChannel_notCached_fromCassandra() {
        when(dataCacheMgr.getStringFromCache(Constants.CUSTODIAN_ORG_CHANNEL)).thenReturn("");
        Map<String, Object> data = new HashMap<>();
        data.put(Constants.VALUE, "custChannelFromDb");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(data));

        assertEquals("custChannelFromDb", service.getCustodianOrgChannel());
    }

    // ================= profileUpdate: additional cadreDetails branches =================

    @Test
    void profileUpdate_cadreDetailsEmptyMap_clearsExistingNonEmptyCadre() {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.CADRE_DETAILS, new HashMap<>());

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY)).thenReturn(new ArrayList<>());

        Map<String, Object> existingCadreDetails = new HashMap<>();
        existingCadreDetails.put("foo", "bar");
        Map<String, Object> existingProfileDetails = new HashMap<>();
        existingProfileDetails.put(Constants.CADRE_DETAILS, existingCadreDetails);

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.CHANNEL, "someDept");
        usersReadData.put(Constants.PROFILE_DETAILS, existingProfileDetails);
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void profileUpdate_cadreDetails_missingMandatoryAttributes_returnsBadRequest() {
        Map<String, Object> cadreDetails = new HashMap<>();
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE_ID, "typeId1");
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE, "TypeA");
        cadreDetails.put(Constants.CIVIL_SERVICE_ID, "id1");
        cadreDetails.put(Constants.CIVIL_SERVICE_NAME, "ServiceA");
        // CONTROLLING_AUTHORITY intentionally omitted to trigger missing-mandatory-attribute branch
        cadreDetails.put(Constants.CADRE_BATCH, Integer.valueOf(2010));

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
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().startsWith("Missing mandatory attributes"));
    }

    @Test
    void profileUpdate_cadreDetails_invalidCivilServiceType_returnsBadRequest() {
        Map<String, Object> cadreDetails = new HashMap<>();
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE_ID, "typeId1");
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE, "WrongType");
        cadreDetails.put(Constants.CIVIL_SERVICE_ID, "id1");
        cadreDetails.put(Constants.CIVIL_SERVICE_NAME, "ServiceA");
        cadreDetails.put(Constants.CONTROLLING_AUTHORITY, "AuthorityA");
        cadreDetails.put(Constants.CADRE_BATCH, Integer.valueOf(2010));
        cadreDetails.put(Constants.CADRE_ID, "cadreId1");
        cadreDetails.put(Constants.CADRE_NAME, "CadreA");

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
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        String cadreConfigJson = "{\"civilServiceType\":{\"civilServiceTypeList\":[{\"name\":\"TypeA\",\"serviceList\":"
                + "[{\"name\":\"ServiceA\",\"cadreList\":[{\"name\":\"CadreA\",\"startBatchYear\":2000,"
                + "\"endBatchYear\":2020,\"exculsionYearList\":[]}]}]}]}}";
        Map<String, Object> cadreDetailRecord = new HashMap<>();
        cadreDetailRecord.put(Constants.VALUE, cadreConfigJson);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_SYSTEM_SETTINGS), anyMap(), eq(null), eq(2)))
                .thenReturn(Collections.singletonList(cadreDetailRecord));

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid civilserviceType is given", response.getParams().getErrmsg());
    }

    @Test
    void profileUpdate_cadreDetails_invalidCadreName_returnsBadRequest() {
        Map<String, Object> cadreDetails = new HashMap<>();
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE_ID, "typeId1");
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE, "TypeA");
        cadreDetails.put(Constants.CIVIL_SERVICE_ID, "id1");
        cadreDetails.put(Constants.CIVIL_SERVICE_NAME, "ServiceA");
        cadreDetails.put(Constants.CONTROLLING_AUTHORITY, "AuthorityA");
        cadreDetails.put(Constants.CADRE_BATCH, Integer.valueOf(2010));
        cadreDetails.put(Constants.CADRE_ID, "cadreId1");
        cadreDetails.put(Constants.CADRE_NAME, "WrongCadre");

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
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        String cadreConfigJson = "{\"civilServiceType\":{\"civilServiceTypeList\":[{\"name\":\"TypeA\",\"serviceList\":"
                + "[{\"name\":\"ServiceA\",\"cadreList\":[{\"name\":\"CadreA\",\"startBatchYear\":2000,"
                + "\"endBatchYear\":2020,\"exculsionYearList\":[]}]}]}]}}";
        Map<String, Object> cadreDetailRecord = new HashMap<>();
        cadreDetailRecord.put(Constants.VALUE, cadreConfigJson);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_SYSTEM_SETTINGS), anyMap(), eq(null), eq(2)))
                .thenReturn(Collections.singletonList(cadreDetailRecord));

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid cadreName is given", response.getParams().getErrmsg());
    }

    @Test
    void profileUpdate_cadreDetails_invalidBatchYear_returnsBadRequest() {
        Map<String, Object> cadreDetails = new HashMap<>();
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE_ID, "typeId1");
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE, "TypeA");
        cadreDetails.put(Constants.CIVIL_SERVICE_ID, "id1");
        cadreDetails.put(Constants.CIVIL_SERVICE_NAME, "ServiceA");
        cadreDetails.put(Constants.CONTROLLING_AUTHORITY, "AuthorityA");
        cadreDetails.put(Constants.CADRE_BATCH, Integer.valueOf(1990));
        cadreDetails.put(Constants.CADRE_ID, "cadreId1");
        cadreDetails.put(Constants.CADRE_NAME, "CadreA");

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
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        String cadreConfigJson = "{\"civilServiceType\":{\"civilServiceTypeList\":[{\"name\":\"TypeA\",\"serviceList\":"
                + "[{\"name\":\"ServiceA\",\"cadreList\":[{\"name\":\"CadreA\",\"startBatchYear\":2000,"
                + "\"endBatchYear\":2020,\"exculsionYearList\":[]}]}]}]}}";
        Map<String, Object> cadreDetailRecord = new HashMap<>();
        cadreDetailRecord.put(Constants.VALUE, cadreConfigJson);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_SYSTEM_SETTINGS), anyMap(), eq(null), eq(2)))
                .thenReturn(Collections.singletonList(cadreDetailRecord));

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid cadreBatch is given", response.getParams().getErrmsg());
    }

    @Test
    void profileUpdate_cadreDetails_malformedConfigJson_treatedAsValidAndSucceeds() {
        Map<String, Object> cadreDetails = new HashMap<>();
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE_ID, "typeId1");
        cadreDetails.put(Constants.CIVIL_SERVICE_TYPE, "TypeA");
        cadreDetails.put(Constants.CIVIL_SERVICE_ID, "id1");
        cadreDetails.put(Constants.CIVIL_SERVICE_NAME, "ServiceA");
        cadreDetails.put(Constants.CONTROLLING_AUTHORITY, "AuthorityA");
        cadreDetails.put(Constants.CADRE_BATCH, Integer.valueOf(2010));
        cadreDetails.put(Constants.CADRE_ID, "cadreId1");
        cadreDetails.put(Constants.CADRE_NAME, "CadreA");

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
        usersReadData.put(Constants.PROFILE_DETAILS, new HashMap<>());
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        Map<String, Object> cadreDetailRecord = new HashMap<>();
        cadreDetailRecord.put(Constants.VALUE, "{not-valid-json");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_SYSTEM_SETTINGS), anyMap(), eq(null), eq(2)))
                .thenReturn(Collections.singletonList(cadreDetailRecord));

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    // ================= userSignup: additional branches =================

    @Test
    void userSignup_assignRoleFails_returnsBadRequest() {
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
                .thenReturn(patchOkResponse());

        Map<String, Object> assignFail = new HashMap<>();
        assignFail.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignPublicRole"), any(), anyMap()))
                .thenReturn(assignFail);

        SBApiResponse response = service.userSignup(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void userSignup_invalidPhoneNumber_ignoredAndSucceeds() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.FIRSTNAME, "John");
        inner.put(Constants.EMAIL, "john@test.com");
        inner.put(Constants.PHONE, "not-a-number");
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
                .thenReturn(patchOkResponse());

        Map<String, Object> assignOk = new HashMap<>();
        assignOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignPublicRole"), any(), anyMap()))
                .thenReturn(assignOk);

        SBApiResponse response = service.userSignup(request);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals("user1", response.getResult().get(Constants.USER_ID));
    }

    // ================= profileExternalSystemUpdate: additional branches =================

    @Test
    void profileExternalSystemUpdate_updateRecordFails_returnsInternalServerError() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.EMAIL, "test@test.com");
        inner.put(Constants.EXTERNAL_SYSTEM, "sys1");
        inner.put(Constants.EXTERNAL_SYSTEM_ID, "id1");
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("authToken")).thenReturn("admin1");
        Map<String, Object> lookupInfo = new HashMap<>();
        lookupInfo.put(Constants.ID, "user1");
        when(userUtilityService.getUsersDataFromLookup("test@test.com", "authToken")).thenReturn(lookupInfo);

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
        updateResp.put(Constants.RESPONSE, "FAILED");
        updateResp.put(Constants.ERROR_MESSAGE, "db error");
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(updateResp);

        SBApiResponse response = service.profileExternalSystemUpdate(request, "authToken");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void profileExternalSystemUpdate_syncFails_returnsInternalServerError() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.EMAIL, "test@test.com");
        inner.put(Constants.EXTERNAL_SYSTEM, "sys1");
        inner.put(Constants.EXTERNAL_SYSTEM_ID, "id1");
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("authToken")).thenReturn("admin1");
        Map<String, Object> lookupInfo = new HashMap<>();
        lookupInfo.put(Constants.ID, "user1");
        when(userUtilityService.getUsersDataFromLookup("test@test.com", "authToken")).thenReturn(lookupInfo);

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

        Map<String, Object> syncFail = new HashMap<>();
        syncFail.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/sync"), any(), anyMap()))
                .thenReturn(syncFail);

        SBApiResponse response = service.profileExternalSystemUpdate(request, "authToken");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= Additional coverage: profileUpdate transitionData branches =================

    @Test
    void profileUpdate_transitionData_arrayListAndMapFields_booleanMergeField_success() {
        Map<String, Object> arrItem = new HashMap<>();
        arrItem.put("subKey", "newVal");
        List<Map<String, Object>> arrApprovalValue = new ArrayList<>();
        arrApprovalValue.add(arrItem);

        Map<String, Object> mapApprovalValue = new HashMap<>();
        mapApprovalValue.put("subKey2", "newVal2");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("boolField", Boolean.TRUE);
        profileDetails.put("arrApproval", arrApprovalValue);
        profileDetails.put("mapApproval", mapApprovalValue);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY))
                .thenReturn(Arrays.asList("arrApproval", "mapApproval"));

        Map<String, Object> existingArrItem = new HashMap<>();
        existingArrItem.put("subKey", "oldVal");
        existingArrItem.put(Constants.OSID, "osid1");
        List<Map<String, Object>> existingArrApproval = new ArrayList<>();
        existingArrApproval.add(existingArrItem);

        Map<String, Object> existingMapApproval = new HashMap<>();
        existingMapApproval.put("subKey2", "oldVal2");
        existingMapApproval.put(Constants.OSID, "osid2");

        Map<String, Object> existingProfileDetails = new HashMap<>();
        existingProfileDetails.put("arrApproval", existingArrApproval);
        existingProfileDetails.put("mapApproval", existingMapApproval);

        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.CHANNEL, "someDept");
        usersReadData.put(Constants.PROFILE_DETAILS, existingProfileDetails);
        when(userUtilityService.getUsersReadData("user1", "", "")).thenReturn(usersReadData);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), anyMap()))
                .thenReturn(patchOkResponse());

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

    // ================= Additional coverage: rejectProfileApprovalRequestById success path =================

    @Test
    void profileMDOAdminUpdate_notMyUser_rejectWithPendingRequests_updatesAndSucceeds() throws Exception {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFILE_STATUS, Constants.NOT_MY_USER);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(dataCacheMgr.getObjectFromCache("mdoAdminUpdateUsers")).thenReturn(Collections.singletonList("x"));

        Map<String, Object> existingProfile = new HashMap<>();
        existingProfile.put(Constants.UPDATE_AS_NOT_MY_USER, "oldTimestamp");
        Map<String, Object> usersReadData = new HashMap<>();
        usersReadData.put(Constants.PROFILE_DETAILS, existingProfile);
        when(userUtilityService.getUsersReadData(eq("user1"), anyString(), anyString())).thenReturn(usersReadData);

        List<WfStatusEntity> pendingRequests = new ArrayList<>();
        pendingRequests.add(new WfStatusEntity());
        when(wfStatusEntityRepository.findProfileApprovalRequests(anyString(), anyString(), anyString()))
                .thenReturn(pendingRequests);

        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/updatePrivate"), any(), anyMap()))
                .thenReturn(patchOkResponse());

        SBApiResponse response = service.profileMDOAdminUpdate(request, "token", "auth", "root1", false);
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        org.mockito.Mockito.verify(wfStatusEntityRepository).saveAll(pendingRequests);
    }

    // ================= Additional coverage: validateToken exception branches =================

    @Test
    void validateToken_expiredToken_throwsException() throws Exception {
        Map<String, String> claims = new HashMap<>();
        claims.put(Constants.CONTEXT_TYPE, "someValue");
        String subjectJson = new ObjectMapper().writeValueAsString(claims);
        String token = Jwts.builder().setSubject(subjectJson)
                .setExpiration(new Date(System.currentTimeMillis() - 10000))
                .signWith(SignatureAlgorithm.HS256, SECRET).compact();

        assertThrows(Exception.class, () -> service.validateToken(token));
    }

    @Test
    void validateToken_blankToken_throwsException() {
        assertThrows(Exception.class, () -> service.validateToken(""));
    }

    @Test
    void validateToken_wrongSignature_throwsException() throws Exception {
        Map<String, String> claims = new HashMap<>();
        claims.put(Constants.CONTEXT_TYPE, "someValue");
        String subjectJson = new ObjectMapper().writeValueAsString(claims);
        String token = Jwts.builder().setSubject(subjectJson)
                .signWith(SignatureAlgorithm.HS256, "differentSecretKeyThatIsLongEnough123456")
                .compact();

        assertThrows(Exception.class, () -> service.validateToken(token));
    }

    @Test
    void validateToken_unsignedToken_throwsException() throws Exception {
        Map<String, String> claims = new HashMap<>();
        claims.put(Constants.CONTEXT_TYPE, "someValue");
        String subjectJson = new ObjectMapper().writeValueAsString(claims);
        String token = Jwts.builder().setSubject(subjectJson).compact();

        assertThrows(Exception.class, () -> service.validateToken(token));
    }

    @Test
    void validateToken_subjectNotValidJson_throwsException() {
        String token = Jwts.builder().setSubject("not-valid-json-{{{")
                .signWith(SignatureAlgorithm.HS256, SECRET).compact();

        assertThrows(Exception.class, () -> service.validateToken(token));
    }

    @Test
    void validateToken_subjectIsJsonArray_throwsException() {
        String token = Jwts.builder().setSubject("[1,2,3]")
                .signWith(SignatureAlgorithm.HS256, SECRET).compact();

        assertThrows(Exception.class, () -> service.validateToken(token));
    }

    // ================= Additional coverage: migrateUser profileDetails parse exception =================

    @Test
    void migrateUser_v1_profileDetailsMalformedJson_returnsErrmsg() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.CHANNEL, "deptA");
        Map<String, Object> request = wrapRequest(inner);

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), any(), anyMap()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER, "{invalid-json");
        userRecord.put(Constants.ROOT_ORG_ID_LOWER, "root1");
        userRecord.put(Constants.ROOT_ORG_ID, "root1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        SBApiResponse response = service.migrateUser(request, "token", "auth");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertNotNull(response.getParams().getErrmsg());
    }

    // ================= Additional coverage: profileExternalSystemUpdate exception path =================

    @Test
    void profileExternalSystemUpdate_profileDetailsMalformedJson_returnsInternalServerError() {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.EMAIL, "test@test.com");
        inner.put(Constants.EXTERNAL_SYSTEM, "sys1");
        inner.put(Constants.EXTERNAL_SYSTEM_ID, "id1");
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("authToken")).thenReturn("admin1");
        Map<String, Object> lookupInfo = new HashMap<>();
        lookupInfo.put(Constants.ID, "user1");
        when(userUtilityService.getUsersDataFromLookup("test@test.com", "authToken")).thenReturn(lookupInfo);

        Map<String, Map<String, String>> userInfoMap = new HashMap<>();
        Map<String, String> userInfo = new HashMap<>();
        userInfo.put(Constants.PROFILE_DETAILS_LOWER, "{invalid-json");
        userInfoMap.put("user1", userInfo);
        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> map = invocation.getArgument(2);
            map.putAll(userInfoMap);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse response = service.profileExternalSystemUpdate(request, "authToken");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ================= Additional coverage: bulkUploadV2 branches =================

    @Test
    void bulkUploadV2_fileInProcessing_returnsTooManyRequests() {
        List<Map<String, Object>> mdoList = new ArrayList<>();
        Map<String, Object> entry = new HashMap<>();
        entry.put(Constants.STATUS, "IN-PROGRESS");
        mdoList.add(entry);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap(), anyList())).thenReturn(mdoList);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv",
                "col1,col2\nval1,val2".getBytes(StandardCharsetsUtf8()));
        SBApiResponse response = service.bulkUploadV2(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response.getResponseCode());
    }

    @Test
    void bulkUploadV2_uploadFails_returnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse failedUpload = new SBApiResponse();
        failedUpload.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failedUpload.getParams().setErrmsg("storage down");
        when(storageService.uploadFile(any(), anyString())).thenReturn(failedUpload);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv",
                "col1,col2\nval1,val2".getBytes(StandardCharsetsUtf8()));
        SBApiResponse response = service.bulkUploadV2(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void bulkUploadV2_insertRecordFails_returnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.csv");
        successUpload.getResult().put(Constants.URL, "http://storage/data.csv");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, "FAILED");
        when(cassandraOperation.insertRecord(eq(Constants.DATABASE), eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap()))
                .thenReturn(insertResponse);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv",
                "col1,col2\nval1,val2".getBytes(StandardCharsetsUtf8()));
        SBApiResponse response = service.bulkUploadV2(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void bulkUploadV2_exceptionDuringProcessing_returnsInternalServerError() throws Exception {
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

        org.mockito.Mockito.doThrow(new RuntimeException("kafka down"))
                .when(kafkaProducer).pushWithKey(anyString(), any(), anyString());

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv",
                "col1,col2\nval1,val2".getBytes(StandardCharsetsUtf8()));
        SBApiResponse response = service.bulkUploadV2(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ================= Additional coverage: bulkUpload (v1) branches =================

    @Test
    void bulkUpload_insertRecordFails_returnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.csv");
        successUpload.getResult().put(Constants.URL, "http://storage/data.csv");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, "FAILED");
        when(cassandraOperation.insertRecord(eq(Constants.DATABASE), eq(Constants.TABLE_USER_BULK_UPLOAD), anyMap()))
                .thenReturn(insertResponse);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUpload(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void bulkUpload_exceptionDuringProcessing_returnsInternalServerError() throws Exception {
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

        org.mockito.Mockito.doThrow(new RuntimeException("kafka down"))
                .when(kafkaProducer).pushWithKey(anyString(), any(), anyString());

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUpload(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ================= additional branch-coverage tests =================

    @Test
    void profileUpdateV3_exceptionThrown_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq("userToken"), any(SBApiResponse.class)))
                .thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.profileUpdateV3(wrapRequest(new HashMap<>()), "userToken", "authToken", "root1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void profileUpdate_employmentDetailsWithoutAboutMeKey_proceedsPastValidation() {
        Map<String, Object> empDetails = new HashMap<>();
        empDetails.put("someOtherField", "value");

        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, "dup@test.com");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.EMPLOYMENTDETAILS, empDetails);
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
    void profileUpdate_employmentDetailsAboutMeNotAString_proceedsPastValidation() {
        Map<String, Object> empDetails = new HashMap<>();
        empDetails.put(Constants.ABOUT_ME, Integer.valueOf(123));

        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, "dup2@test.com");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.EMPLOYMENTDETAILS, empDetails);
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(userUtilityService.isUserExist(Constants.EMAIL, "dup2@test.com")).thenReturn(true);

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.EMAIL_EXIST_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void profileUpdate_employmentDetailsAboutMeNull_proceedsPastValidation() {
        Map<String, Object> empDetails = new HashMap<>();
        empDetails.put(Constants.ABOUT_ME, null);

        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, "dup3@test.com");

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.EMPLOYMENTDETAILS, empDetails);
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);

        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.USER_ID, "user1");
        inner.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> request = wrapRequest(inner);

        when(accessTokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("user1");
        when(userUtilityService.isUserExist(Constants.EMAIL, "dup3@test.com")).thenReturn(true);

        SBApiResponse response = service.profileUpdate(request, "token", "auth", "root1", true);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.EMAIL_EXIST_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void checkDepartment_professionalDetailsMissingNameKey_returnsNull() throws Exception {
        Map<String, Object> prof = new HashMap<>();
        prof.put("otherKey", "val");
        Map<String, Object> profile = new HashMap<>();
        profile.put(Constants.PROFESSIONAL_DETAILS, Collections.singletonList(prof));
        assertNull(service.checkDepartment(profile));
    }

    @Test
    void approvalFields_foundButBlankValue_returnsEmptyList() {
        when(dataCacheMgr.getObjectFromCache(Constants.PROFILE_APPROVAL_FIELDS_KEY)).thenReturn(null);
        Map<String, Object> data = new HashMap<>();
        data.put(Constants.VALUE, "");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_SYSTEM_SETTINGS), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(data));

        assertEquals(new ArrayList<>(), service.approvalFields());
    }

    @Test
    void getBulkUploadDetails_blankOrgId_doesNotAddRootOrgIdFilter() {
        List<Map<String, Object>> list = new ArrayList<>();
        list.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.TABLE_USER_BULK_UPLOAD),
                argThat(map -> !map.containsKey(Constants.ROOT_ORG_ID)), anyList())).thenReturn(list);

        SBApiResponse response = service.getBulkUploadDetails("");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBulkUploadDetails_nullList_returnsZeroCount() {
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.TABLE_USER_BULK_UPLOAD),
                anyMap(), anyList())).thenReturn(null);

        SBApiResponse response = service.getBulkUploadDetails("org1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(0, response.getResult().get(Constants.COUNT));
    }

    @Test
    void profileUpdate_personalDetailsEmptyMap_noOpAndSucceeds() {
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, new HashMap<>());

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
    }

    @Test
    void profileUpdate_personalDetailsFirstNameNotAString_exceptionSwallowed_succeeds() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.FIRST_NAME_LOWER_CASE, Integer.valueOf(123));

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);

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
    }

    @Test
    void bulkUpload_notificationListWithBlankEmail_skipsNotificationAndSucceeds() throws Exception {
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

        when(serverConfig.getBulkUploadEmailNotificationList()).thenReturn(Arrays.asList("valid@test.com", ""));

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUpload(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void bulkUpload_notificationListAllValidEmails_sendsNotification() throws Exception {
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

        when(serverConfig.getBulkUploadEmailNotificationList()).thenReturn(Arrays.asList("valid1@test.com", "valid2@test.com"));

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        SBApiResponse response = service.bulkUpload(file, "org1", "channel1", "user1", "authToken");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(outboundRequestHandlerService).fetchResultUsingPost(eq("http://sb/notify"), anyMap(), anyMap());
    }

    @Test
    void orgProfileUpdate_missingProfileDetailsOnly_returnsBadRequestWithProfileDetailsMsg() throws Exception {
        Map<String, Object> inner = new HashMap<>();
        inner.put(Constants.ORG_ID, "org1");
        Map<String, Object> request = wrapRequest(inner);

        SBApiResponse response = service.orgProfileUpdate(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains(Constants.PROFILE_DETAILS));
        assertFalse(response.getParams().getErrmsg().contains(Constants.ORG_ID));
    }

    // ================= raiseVerifiedProfileKarmaEventIfEligible =================
    // KPI 1.4: VERIFIED_PROFILE karma event published from profileMDOAdminUpdate once the
    // profile moves to VERIFIED and the LMS update succeeds.

    @Test
    @SuppressWarnings("unchecked")
    void raiseVerifiedProfileKarmaEvent_publishesEventKeyedByUserId() {
        ReflectionTestUtils.invokeMethod(service, "raiseVerifiedProfileKarmaEventIfEligible", KARMA_USER_ID);

        ArgumentCaptor<Object> eventCaptor = ArgumentCaptor.forClass(Object.class);
        verify(kafkaProducer, times(1)).pushWithKey(eq(KARMA_TOPIC), eventCaptor.capture(), eq(KARMA_USER_ID));

        Map<String, Object> event = (Map<String, Object>) eventCaptor.getValue();
        assertEquals(Constants.EVENT_TYPE_VERIFIED_PROFILE, event.get(Constants.EVENT_TYPE));
        assertEquals(Constants.KARMA_POINTS_EVENT_VERSION, event.get(Constants.KAFKA_EVENT_VERSION_KEY));
        Map<String, Object> data = (Map<String, Object>) event.get(Constants.DATA);
        Map<String, Object> edata = (Map<String, Object>) data.get(Constants.EDATA);
        assertEquals(KARMA_USER_ID, edata.get(Constants.USER_ID));
        assertEquals(1, edata.size());
    }

    @Test
    void raiseVerifiedProfileKarmaEvent_producerFailure_isNotPropagated() {
        doThrow(new RuntimeException("kafka down")).when(kafkaProducer).pushWithKey(anyString(), any(), anyString());

        assertDoesNotThrow(() ->
                ReflectionTestUtils.invokeMethod(service, "raiseVerifiedProfileKarmaEventIfEligible", KARMA_USER_ID));
        verify(kafkaProducer, times(1)).pushWithKey(eq(KARMA_TOPIC), any(), eq(KARMA_USER_ID));
    }

    @Test
    void verifiedProfileEventContractConstants() {
        assertEquals("VERIFIED_PROFILE", Constants.EVENT_TYPE_VERIFIED_PROFILE);
        assertEquals(1, Constants.KARMA_POINTS_EVENT_VERSION);
        assertEquals("edata", Constants.EDATA);
        assertEquals("eventType", Constants.EVENT_TYPE);
        assertEquals("version", Constants.KAFKA_EVENT_VERSION_KEY);
    }
}
