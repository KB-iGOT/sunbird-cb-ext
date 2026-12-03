package org.sunbird.user.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.RestTemplate;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SearchUserApiResp;
import org.sunbird.common.model.SunbirdApiResp;
import org.sunbird.common.model.SunbirdApiResultResponse;
import org.sunbird.common.model.SunbirdApiRespResult;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.core.cipher.DecryptServiceImpl;
import org.sunbird.core.exception.ApplicationLogicError;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.sunbird.telemetry.model.LastLoginInfo;
import org.sunbird.user.registration.model.UserRegistration;
import org.sunbird.user.util.TelemetryUtils;
import org.sunbird.user.util.notificationUtill.NotificationTriggerService;

import java.io.IOException;
import java.lang.reflect.Field;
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
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserUtilityServiceImplTest {

    @Mock private RestTemplate restTemplate;
    @Mock private CbExtServerProperties cbExtServerProperties;
    @Mock private TelemetryUtils telemetryUtils;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private DecryptServiceImpl decryptService;
    @Mock private IndexerService indexerService;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private NotificationTriggerService notificationTriggerService;
    @Mock private ContentService contentService;

    private UserUtilityServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new UserUtilityServiceImpl();
        service.restTemplate = restTemplate;
        service.props = cbExtServerProperties;
        service.serverConfig = cbExtServerProperties;
        service.telemetryUtils = telemetryUtils;
        service.outboundRequestHandlerService = outboundRequestHandlerService;
        service.decryptService = decryptService;
        service.indexerService = indexerService;
        service.objectMapper = new ObjectMapper();
        service.accessTokenValidator = accessTokenValidator;
        service.notificationTriggerService = notificationTriggerService;
        service.contentService = contentService;

        Field field = UserUtilityServiceImpl.class.getDeclaredField("cassandraOperation");
        field.setAccessible(true);
        field.set(service, cassandraOperation);

        when(cbExtServerProperties.getSbUrl()).thenReturn("http://sb");
        when(cbExtServerProperties.getUserSearchEndPoint()).thenReturn("/user/search");
    }

    private UserRegistration validUserRegistration() {
        UserRegistration ur = new UserRegistration();
        ur.setRegistrationCode("REG-1");
        ur.setEmail("john@example.com");
        ur.setChannel("channel1");
        ur.setFirstName("John");
        ur.setPhone("9876543210");
        ur.setOrgName("Org One");
        return ur;
    }

    // ---------- validateUser ----------

    @Test
    void validateUser_singleArgDelegatesAndReturnsTrue() {
        SunbirdApiResp resp = new SunbirdApiResp();
        resp.setResponseCode("OK");
        SunbirdApiResultResponse respResp = new SunbirdApiResultResponse();
        respResp.setCount(1);
        SunbirdApiRespResult result = new SunbirdApiRespResult();
        result.setResponse(respResp);
        resp.setResult(result);
        when(restTemplate.postForObject(anyString(), any(), eq(SunbirdApiResp.class))).thenReturn(resp);

        assertTrue(service.validateUser("u1"));
    }

    @Test
    void validateUser_noResultReturnsFalse() {
        SunbirdApiResp resp = new SunbirdApiResp();
        resp.setResponseCode("FAILED");
        when(restTemplate.postForObject(anyString(), any(), eq(SunbirdApiResp.class))).thenReturn(resp);

        assertFalse(service.validateUser("org1", "u1"));
    }

    @Test
    void validateUser_exceptionThrowsApplicationLogicError() {
        when(restTemplate.postForObject(anyString(), any(), eq(SunbirdApiResp.class)))
                .thenThrow(new RuntimeException("down"));

        assertThrows(ApplicationLogicError.class, () -> service.validateUser("org1", "u1"));
    }

    // ---------- getUsersDataFromUserIds(rootOrg, userIds, source) ----------

    @Test
    void getUsersDataFromUserIds_rootOrgVariant_success() {
        org.sunbird.common.model.SearchUserApiContent content = new org.sunbird.common.model.SearchUserApiContent();
        content.setUserId("u1");
        SearchUserApiResp resp = new SearchUserApiResp();
        resp.setResponseCode("OK");
        org.sunbird.common.model.SearchUserApiRespResult result = new org.sunbird.common.model.SearchUserApiRespResult();
        org.sunbird.common.model.SearchUserAPIResponse apiResp = new org.sunbird.common.model.SearchUserAPIResponse();
        apiResp.setCount(1);
        apiResp.setContent(Collections.singletonList(content));
        result.setResponse(apiResp);
        resp.setResult(result);
        when(restTemplate.postForObject(anyString(), any(), eq(org.sunbird.common.model.SearchUserApiResp.class)))
                .thenReturn(resp);

        Map<String, Object> out = service.getUsersDataFromUserIds("org1", Arrays.asList("u1"), null);

        assertEquals(1, out.size());
        assertNotNull(out.get("u1"));
    }

    @Test
    void getUsersDataFromUserIds_rootOrgVariant_exception() {
        when(restTemplate.postForObject(anyString(), any(), eq(org.sunbird.common.model.SearchUserApiResp.class)))
                .thenThrow(new RuntimeException("down"));

        List<String> userIds = Arrays.asList("u1");
        assertThrows(ApplicationLogicError.class,
                () -> service.getUsersDataFromUserIds("org1", userIds, null));
    }

    // ---------- getUsersDataFromUserIds(userIds, fields, authToken) ----------

    private Map<String, Object> searchRespMap(int count, List<Map<String, Object>> content) {
        Map<String, Object> response = new HashMap<>();
        response.put("count", count);
        response.put("content", content);
        Map<String, Object> result = new HashMap<>();
        result.put("response", response);
        Map<String, Object> root = new HashMap<>();
        root.put("responseCode", "OK");
        root.put("result", result);
        return root;
    }

    @Test
    void getUsersDataFromUserIds_fieldsVariant_successSetsDefaultProfileDetails() {
        Map<String, Object> userMap = new HashMap<>();
        userMap.put("userId", "u1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), isNull()))
                .thenReturn(searchRespMap(1, Collections.singletonList(userMap)));

        Map<String, Object> out = service.getUsersDataFromUserIds(Arrays.asList("u1"), Arrays.asList("firstName"), "token");

        assertEquals(1, out.size());
    }

    @Test
    void getUsersDataFromUserIds_fieldsVariant_zeroCountReturnsEmpty() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), isNull()))
                .thenReturn(searchRespMap(0, Collections.emptyList()));

        Map<String, Object> out = service.getUsersDataFromUserIds(Arrays.asList("u1"), Arrays.asList("firstName"), "token");

        assertTrue(out.isEmpty());
    }

    @Test
    void getUsersDataFromUserIds_fieldsVariant_exception() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), isNull()))
                .thenThrow(new RuntimeException("down"));

        List<String> userIds = Arrays.asList("u1");
        List<String> fields = Arrays.asList("firstName");
        assertThrows(ApplicationLogicError.class,
                () -> service.getUsersDataFromUserIds(userIds, fields, "token"));
    }

    // ---------- updateLogin ----------

    @Test
    void updateLogin_noExistingRecordInsertsAndPushesTelemetry() {
        LastLoginInfo info = new LastLoginInfo("u1", 1L, new java.util.Date(), "org1");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.LOGIN_TABLE), anyMap(), isNull()))
                .thenReturn(Collections.emptyList());

        Map<String, Object> out = service.updateLogin(info);

        assertEquals(Boolean.TRUE, out.get("u1"));
        verify(cassandraOperation).insertRecord(eq(Constants.DATABASE), eq(Constants.LOGIN_TABLE), anyMap());
        verify(telemetryUtils).pushDataToKafka(any(), any());
    }

    @Test
    void updateLogin_existingRecordSkipsInsert() {
        LastLoginInfo info = new LastLoginInfo("u1", 1L, new java.util.Date(), "org1");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.LOGIN_TABLE), anyMap(), isNull()))
                .thenReturn(Collections.singletonList(new HashMap<>()));

        service.updateLogin(info);

        verify(cassandraOperation, never()).insertRecord(anyString(), anyString(), anyMap());
    }

    @Test
    void updateLogin_exceptionThrowsApplicationLogicError() {
        LastLoginInfo info = new LastLoginInfo("u1", 1L, new java.util.Date(), "org1");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenThrow(new RuntimeException("db down"));

        assertThrows(ApplicationLogicError.class, () -> service.updateLogin(info));
    }

    // ---------- getUsersReadData ----------

    @Test
    void getUsersReadData_returnsResponseMap() {
        Map<String, Object> responseInner = new HashMap<>();
        responseInner.put("userId", "u1");
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, responseInner);
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESULT, result);
        when(outboundRequestHandlerService.fetchUsingGetWithHeadersProfile(anyString(), anyMap())).thenReturn(readData);

        Map<String, Object> out = service.getUsersReadData("u1", "auth", "xauth");

        assertEquals("u1", out.get("userId"));
    }

    // ---------- createUser / updateUser / assignRole / createNodeBBUser / getActivationLink / sendWelcomeEmail ----------

    private Map<String, Object> okResponse(Map<String, Object> result) {
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESPONSE_CODE, Constants.OK);
        if (result != null) {
            readData.put(Constants.RESULT, result);
        }
        return readData;
    }

    private Map<String, Object> failResponse() {
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESPONSE_CODE, "FAILED");
        return readData;
    }

    @Test
    void createUser_fullSuccessFlow() {
        Map<String, Object> createResult = new HashMap<>();
        createResult.put(Constants.USER_ID, "u1");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb" + null), any(), any()))
                .thenReturn(null); // placeholder, overridden below by more specific stubs
        when(cbExtServerProperties.getLmsUserCreatePath()).thenReturn("/create");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/create"), any(), any()))
                .thenReturn(okResponse(createResult));

        Map<String, Object> readDataResponse = new HashMap<>();
        readDataResponse.put(Constants.USER_NAME, "john123");
        readDataResponse.put(Constants.ROOT_ORG_ID, "org1");
        Map<String, Object> readDataResult = new HashMap<>();
        readDataResult.put(Constants.RESPONSE, readDataResponse);
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESULT, readDataResult);
        when(cbExtServerProperties.getLmsUserReadPath()).thenReturn("/read/");
        when(outboundRequestHandlerService.fetchUsingGetWithHeadersProfile(anyString(), anyMap())).thenReturn(readData);

        when(cbExtServerProperties.getLmsUserUpdatePrivatePath()).thenReturn("/update");
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), any()))
                .thenReturn(okResponse(null));
        when(cbExtServerProperties.getSbAssignPublicRolePath()).thenReturn("/assign");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assign"), any(), any()))
                .thenReturn(okResponse(null));
        when(cbExtServerProperties.getSbResetPasswordPath()).thenReturn("/reset");
        Map<String, Object> activationResult = new HashMap<>();
        activationResult.put(Constants.LINK, "http://link");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/reset"), any(), any()))
                .thenReturn(okResponse(activationResult));
        when(cbExtServerProperties.getSbSendNotificationEmailPath()).thenReturn("/notify");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/notify"), any(), any()))
                .thenReturn(okResponse(null));

        UserRegistration ur = validUserRegistration();
        boolean out = service.createUser(ur);

        assertTrue(out);
    }

    @Test
    void createUser_apiFailureReturnsFalse() {
        when(cbExtServerProperties.getLmsUserCreatePath()).thenReturn("/create");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/create"), any(), any()))
                .thenReturn(failResponse());

        boolean out = service.createUser(validUserRegistration());

        assertFalse(out);
    }

    @Test
    void createUser_exceptionCaughtReturnsFalse() {
        when(cbExtServerProperties.getLmsUserCreatePath()).thenReturn("/create");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/create"), any(), any()))
                .thenThrow(new RuntimeException("down"));

        boolean out = service.createUser(validUserRegistration());

        assertFalse(out);
    }

    @Test
    void updateUser_failureResponseReturnsFalse() {
        when(cbExtServerProperties.getLmsUserUpdatePrivatePath()).thenReturn("/update");
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), any()))
                .thenReturn(failResponse());

        boolean out = service.updateUser(validUserRegistration());

        assertFalse(out);
    }

    @Test
    void updateUser_successButAssignRoleFailsSkipsNodeBB() {
        when(cbExtServerProperties.getLmsUserUpdatePrivatePath()).thenReturn("/update");
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), any()))
                .thenReturn(okResponse(null));
        when(cbExtServerProperties.getSbAssignPublicRolePath()).thenReturn("/assign");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assign"), any(), any()))
                .thenReturn(failResponse());

        UserRegistration ur = validUserRegistration();
        ur.setGroup("GroupA");
        ur.setPosition("Dev");
        ur.setTag(Collections.singletonList("t1"));
        ur.setExternalSystemId("ext1");
        ur.setExternalSystem("sys1");

        boolean out = service.updateUser(ur);

        assertFalse(out);
        verify(outboundRequestHandlerService, never()).fetchResultUsingPost(eq("http://sb/reset"), any(), any());
    }

    @Test
    void assignRole_successAndFailure() {
        when(cbExtServerProperties.getSbAssignPublicRolePath()).thenReturn("/assign");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assign"), any(), any()))
                .thenReturn(okResponse(null));
        assertTrue(service.assignRole("org1", "u1", "details"));

        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assign"), any(), any()))
                .thenReturn(failResponse());
        assertFalse(service.assignRole("org1", "u1", "details"));
    }

    @Test
    void getActivationLink_notOkReturnsFalse() {
        when(cbExtServerProperties.getSbResetPasswordPath()).thenReturn("/reset");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/reset"), any(), any()))
                .thenReturn(failResponse());

        assertFalse(service.getActivationLink(validUserRegistration()));
    }

    @Test
    void getActivationLink_okButEmptyResultReturnsFalse() {
        when(cbExtServerProperties.getSbResetPasswordPath()).thenReturn("/reset");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/reset"), any(), any()))
                .thenReturn(okResponse(new HashMap<>()));

        assertFalse(service.getActivationLink(validUserRegistration()));
    }

    @Test
    void createNodeBBUser_delegatesToActivationLink() {
        when(cbExtServerProperties.getSbResetPasswordPath()).thenReturn("/reset");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/reset"), any(), any()))
                .thenReturn(failResponse());

        assertFalse(service.createNodeBBUser(validUserRegistration()));
    }

    @Test
    void sendWelcomeEmail_successAndFailure() {
        when(cbExtServerProperties.getSbSendNotificationEmailPath()).thenReturn("/notify");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/notify"), any(), any()))
                .thenReturn(okResponse(null));

        assertTrue(service.sendWelcomeEmail("http://link", validUserRegistration()));

        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/notify"), any(), any()))
                .thenReturn(failResponse());

        assertFalse(service.sendWelcomeEmail("http://link", validUserRegistration()));
    }

    // ---------- getUserDetails(userIds, fields) ----------

    @Test
    void getUserDetailsListVariant_successParsesProfile() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.FIRST_NAME_LOWER_CASE, "John");
        personalDetails.put(Constants.PRIMARY_EMAIL, "john@example.com");
        HashMap<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("personalDetails", personalDetails);
        Map<String, Object> userProfile = new HashMap<>();
        userProfile.put("profileDetails", profileDetails);
        userProfile.put(Constants.IDENTIFIER, "u1");
        userProfile.put(Constants.ROOT_ORG_ID, "org1");
        userProfile.put(Constants.CHANNEL, "ch1");

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), isNull()))
                .thenReturn(searchRespMap(1, Collections.singletonList(userProfile)));

        Map<String, Map<String, String>> out = service.getUserDetails(Arrays.asList("u1"), Arrays.asList("firstName"));

        assertEquals(1, out.size());
        assertEquals("u1", out.get("u1").get(Constants.USER_ID));
    }

    @Test
    void getUserDetailsListVariant_zeroCountReturnsEmpty() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), isNull()))
                .thenReturn(searchRespMap(0, Collections.emptyList()));

        Map<String, Map<String, String>> out = service.getUserDetails(Arrays.asList("u1"), Arrays.asList("firstName"));

        assertTrue(out.isEmpty());
    }

    @Test
    void getUserDetailsListVariant_exceptionReturnsEmpty() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), isNull()))
                .thenThrow(new RuntimeException("down"));

        Map<String, Map<String, String>> out = service.getUserDetails(Arrays.asList("u1"), Arrays.asList("firstName"));

        assertTrue(out.isEmpty());
    }

    // ---------- getUserDetailsFromDB / enrichUserInfo ----------

    @Test
    void getUserDetailsFromDB_decryptsPhoneAndEmailSkipsExisting() {
        Map<String, Object> existing = new HashMap<>();
        existing.put("phone", new HashMap<>());
        Map<String, Map<String, String>> userInfoMap = new HashMap<>();
        userInfoMap.put("uExisting", new HashMap<>());

        Map<String, Object> dbUser1 = new HashMap<>();
        dbUser1.put(Constants.USER_ID, "uExisting");
        Map<String, Object> dbUser2 = new HashMap<>();
        dbUser2.put(Constants.USER_ID, "u2");
        dbUser2.put(Constants.PHONE, "encPhone");
        dbUser2.put(Constants.EMAIL, "");

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenReturn(Arrays.asList(dbUser1, dbUser2));
        when(decryptService.decryptString("encPhone")).thenReturn("9999999999");

        service.getUserDetailsFromDB(Arrays.asList("uExisting", "u2"), Arrays.asList(Constants.PHONE, Constants.EMAIL), userInfoMap);

        assertEquals(2, userInfoMap.size());
        assertEquals("9999999999", userInfoMap.get("u2").get(Constants.PHONE));
    }

    @Test
    void getUserDetailsFromDB_invalidDecryptLogsError() {
        Map<String, Object> dbUser = new HashMap<>();
        dbUser.put(Constants.USER_ID, "u1");
        dbUser.put(Constants.PHONE, "encPhone");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(dbUser));
        when(decryptService.decryptString("encPhone")).thenReturn("");

        Map<String, Map<String, String>> userInfoMap = new HashMap<>();
        service.getUserDetailsFromDB(Arrays.asList("u1"), Arrays.asList(Constants.PHONE), userInfoMap);

        assertEquals(1, userInfoMap.size());
    }

    @Test
    void getUserDetailsFromDB_exceptionIsSwallowed() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db down"));

        Map<String, Map<String, String>> userInfoMap = new HashMap<>();
        service.getUserDetailsFromDB(Arrays.asList("u1"), Arrays.asList(Constants.PHONE), userInfoMap);

        assertTrue(userInfoMap.isEmpty());
    }

    @Test
    void getUserDetailsFromDB_nonDecryptedFieldCopiedDirectly() {
        Map<String, Object> dbUser = new HashMap<>();
        dbUser.put(Constants.USER_ID, "u1");
        dbUser.put(Constants.FIRSTNAME, "John");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(dbUser));

        Map<String, Map<String, String>> userInfoMap = new HashMap<>();
        service.getUserDetailsFromDB(Arrays.asList("u1"), Arrays.asList(Constants.FIRSTNAME), userInfoMap);

        assertEquals("John", userInfoMap.get("u1").get(Constants.FIRSTNAME));
    }

    @Test
    void enrichUserInfo_decryptsMatchingFields() {
        Map<String, Map<String, String>> userInfoMap = new HashMap<>();
        Map<String, String> entry = new HashMap<>();
        entry.put(Constants.PHONE, "encPhone");
        userInfoMap.put("u1", entry);
        when(decryptService.decryptString("encPhone")).thenReturn("9999999999");

        service.enrichUserInfo(Arrays.asList(Constants.PHONE), userInfoMap);

        assertEquals("9999999999", userInfoMap.get("u1").get(Constants.PHONE));
    }

    // ---------- isUserExist ----------

    @Test
    void isUserExist_countNonZeroReturnsTrue() {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.COUNT, 2);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, response);
        Map<String, Object> readData = new HashMap<>();
        readData.put("responseCode", "OK");
        readData.put("result", result);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(readData);

        assertTrue(service.isUserExist(Constants.EMAIL, "a@b.com"));
    }

    @Test
    void isUserExist_countZeroReturnsFalse() {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.COUNT, 0);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, response);
        Map<String, Object> readData = new HashMap<>();
        readData.put("responseCode", "OK");
        readData.put("result", result);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(readData);

        assertFalse(service.isUserExist(Constants.EMAIL, "a@b.com"));
    }

    @Test
    void isUserExist_nullResponseReturnsTrueDefault() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(null);

        assertTrue(service.isUserExist(Constants.EMAIL, "a@b.com"));
    }

    @Test
    void isUserExist_exceptionThrowsApplicationLogicError() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenThrow(new RuntimeException("down"));

        assertThrows(ApplicationLogicError.class, () -> service.isUserExist(Constants.EMAIL, "a@b.com"));
    }

    // ---------- validateGroup / validateGender / validateCategory ----------

    @Test
    void validateGroup_trueAndFalse() {
        when(cbExtServerProperties.getBulkUploadGroupValue()).thenReturn(Arrays.asList("GroupA"));
        assertTrue(service.validateGroup("GroupA"));
        assertFalse(service.validateGroup("GroupB"));
    }

    @Test
    void validateGender_trueAndFalse() {
        when(cbExtServerProperties.getBulkUploadGenderValue()).thenReturn(Arrays.asList("Male"));
        assertTrue(service.validateGender("Male"));
        assertFalse(service.validateGender("Other"));
    }

    @Test
    void validateCategory_trueAndFalse() {
        when(cbExtServerProperties.getBulkUploadCategoryValue()).thenReturn(Arrays.asList("General"));
        assertTrue(service.validateCategory("General"));
        assertFalse(service.validateCategory("OBC"));
    }

    // ---------- createBulkUploadUser / updateBulkUploadUser ----------

    @Test
    void createBulkUploadUser_successReturnsResponseCode() {
        when(cbExtServerProperties.getLmsBulkUserCreatePath()).thenReturn("/bulk/create");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/bulk/create"), any(), anyMap()))
                .thenReturn(okResponse(null));

        UserRegistration ur = validUserRegistration();
        ur.setGroup("GroupA");
        ur.setTag(Collections.singletonList("t1"));
        ur.setExternalSystemId("ext1");
        ur.setExternalSystem("sys1");
        ur.setUserAuthToken("tok123");

        String out = service.createBulkUploadUser(ur);

        assertEquals(Constants.OK, out);
    }

    @Test
    void createBulkUploadUser_withAllOptionalFieldsAndRolesCoversAllProfileBranches() {
        when(cbExtServerProperties.getLmsBulkUserCreatePath()).thenReturn("/bulk/create");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/bulk/create"), any(), anyMap()))
                .thenReturn(okResponse(null));

        UserRegistration ur = validUserRegistration();
        ur.setGroup("GroupA");
        ur.setPosition("Developer");
        ur.setTag(Collections.singletonList("t1"));
        ur.setExternalSystemId("ext1");
        ur.setExternalSystem("sys1");
        ur.setEmployeeId("E1");
        ur.setPincode("123456");
        ur.setDob("2000-01-01");
        ur.setCategory("General");
        ur.setDomicileMedium("English");
        ur.setGender("Male");
        ur.setRoles(Collections.singletonList("CUSTOM_ROLE"));
        ur.setUserAuthToken("tok123");

        String out = service.createBulkUploadUser(ur);

        assertEquals(Constants.OK, out);
    }

    @Test
    void createBulkUploadUser_failureWithParamsReturnsErrorMessage() {
        when(cbExtServerProperties.getLmsBulkUserCreatePath()).thenReturn("/bulk/create");
        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, "bad request");
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESPONSE_CODE, "FAILED");
        readData.put(Constants.PARAMS, params);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/bulk/create"), any(), anyMap()))
                .thenReturn(readData);

        String out = service.createBulkUploadUser(validUserRegistration());

        assertEquals("bad request", out);
    }

    @Test
    void createBulkUploadUser_failureWithoutParamsReturnsDefault() {
        when(cbExtServerProperties.getLmsBulkUserCreatePath()).thenReturn("/bulk/create");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/bulk/create"), any(), anyMap()))
                .thenReturn(failResponse());

        String out = service.createBulkUploadUser(validUserRegistration());

        assertEquals(Constants.BULK_USER_CREATE_API_FAILED, out);
    }

    @Test
    void createBulkUploadUser_exceptionReturnsDefault() {
        when(cbExtServerProperties.getLmsBulkUserCreatePath()).thenReturn("/bulk/create");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/bulk/create"), any(), anyMap()))
                .thenThrow(new RuntimeException("down"));

        String out = service.createBulkUploadUser(validUserRegistration());

        assertEquals(Constants.BULK_USER_CREATE_API_FAILED, out);
    }

    @Test
    void updateBulkUploadUser_successReturnsResponseCode() {
        when(cbExtServerProperties.getLmsUserUpdatePrivatePath()).thenReturn("/update");
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), any()))
                .thenReturn(okResponse(null));

        UserRegistration ur = validUserRegistration();
        ur.setEmployeeId("E1");
        ur.setPincode("123456");
        ur.setDob("2000-01-01");
        ur.setCategory("General");
        ur.setDomicileMedium("English");
        ur.setGender("Male");
        ur.setPosition("Dev");
        ur.setGroup("GroupA");
        ur.setTag(Collections.singletonList("t1"));
        ur.setExternalSystemId("ext1");
        ur.setExternalSystem("sys1");

        String out = service.updateBulkUploadUser(ur);

        assertEquals(Constants.OK, out);
    }

    @Test
    void updateBulkUploadUser_failureWithParamsReturnsErrorMessage() {
        when(cbExtServerProperties.getLmsUserUpdatePrivatePath()).thenReturn("/update");
        Map<String, Object> params = new HashMap<>();
        params.put(Constants.ERROR_MESSAGE, "bad update");
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESPONSE_CODE, "FAILED");
        readData.put(Constants.PARAMS, params);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), any()))
                .thenReturn(readData);

        String out = service.updateBulkUploadUser(validUserRegistration());

        assertEquals("bad update", out);
    }

    @Test
    void updateBulkUploadUser_failureWithoutParamsReturnsDefault() {
        when(cbExtServerProperties.getLmsUserUpdatePrivatePath()).thenReturn("/update");
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), any()))
                .thenReturn(failResponse());

        String out = service.updateBulkUploadUser(validUserRegistration());

        assertEquals(Constants.BULK_USER_UPDATE_API_FAILED, out);
    }

    // ---------- getUserDetailsFromES (ES SearchResponse/SearchHits cannot be meaningfully mocked:
    //            their accessors are declared on final/concrete ES client classes that this
    //            project's Mockito mock-maker cannot intercept; only the propagated-exception
    //            branch is verified here, consistent with the approach already used in
    //            UserRegistrationServiceImplTest for the same limitation) ----------

    @Test
    void getUserDetailsFromES_propagatesIOException() throws Exception {
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenThrow(new IOException("es down"));
        when(cbExtServerProperties.getSbEsUserProfileIndex()).thenReturn("idx");
        when(cbExtServerProperties.getSbEsProfileIndexType()).thenReturn("type");

        assertThrows(IOException.class, () -> service.getUserDetailsFromES(Arrays.asList("u1"), Arrays.asList("firstName")));
    }

    @Test
    void getUserDetailsFromES_singlePageReturnsUserInfoMap() throws Exception {
        when(cbExtServerProperties.getSbEsUserProfileIndex()).thenReturn("idx");
        when(cbExtServerProperties.getSbEsProfileIndexType()).thenReturn("type");

        SearchHit hit = mock(SearchHit.class);
        Map<String, Object> hitSource = new HashMap<>();
        hitSource.put(Constants.USER_ID, "u1");
        when(hit.getSourceAsMap()).thenReturn(hitSource);

        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        when(searchHits.getTotalHits()).thenReturn(1L);

        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        Map<String, Map<String, Object>> result = service.getUserDetailsFromES(Arrays.asList("u1"), Arrays.asList("firstName"));

        assertEquals(1, result.size());
        assertEquals("u1", result.get("u1").get(Constants.USER_ID));
    }

    @Test
    void getUserDetailsFromES_withPrimaryEmailAndMobileSetsBothFields() throws Exception {
        when(cbExtServerProperties.getSbEsUserProfileIndex()).thenReturn("idx");
        when(cbExtServerProperties.getSbEsProfileIndexType()).thenReturn("type");

        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put("primaryEmail", "found@b.com");
        personalDetails.put("mobile", "9876543210");
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("personalDetails", personalDetails);
        Map<String, Object> hitSource = new HashMap<>();
        hitSource.put(Constants.USER_ID, "u1");
        hitSource.put("profileDetails", profileDetails);

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(hitSource);

        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.iterator()).thenReturn(Collections.singletonList(hit).iterator());
        when(searchHits.getTotalHits()).thenReturn(1L);

        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        Map<String, Map<String, Object>> result = service.getUserDetailsFromES(Arrays.asList("u1"), Arrays.asList("firstName"));

        assertEquals("found@b.com", result.get("u1").get(Constants.EMAIL));
        assertEquals("9876543210", result.get("u1").get(Constants.PHONE));
    }

    // ---------- getUsersDataFromLookup ----------

    @Test
    void getUsersDataFromLookup_successReturnsFirstResult() {
        when(cbExtServerProperties.getLmsUserLookupPath()).thenReturn("/lookup");
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.USER_ID, "u1");
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, Collections.singletonList(recordItem));
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/lookup"), any(), anyMap()))
                .thenReturn(okResponse(result));

        Map<String, Object> out = service.getUsersDataFromLookup("a@b.com", "token");

        assertEquals("u1", out.get(Constants.USER_ID));
    }

    @Test
    void getUsersDataFromLookup_emptyResponseListReturnsEmptyMap() {
        when(cbExtServerProperties.getLmsUserLookupPath()).thenReturn("/lookup");
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, Collections.emptyList());
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/lookup"), any(), anyMap()))
                .thenReturn(okResponse(result));

        Map<String, Object> out = service.getUsersDataFromLookup("a@b.com", null);

        assertTrue(out.isEmpty());
    }

    @Test
    void getUsersDataFromLookup_notOkReturnsEmptyMap() {
        when(cbExtServerProperties.getLmsUserLookupPath()).thenReturn("/lookup");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/lookup"), any(), anyMap()))
                .thenReturn(failResponse());

        Map<String, Object> out = service.getUsersDataFromLookup("a@b.com", null);

        assertTrue(out.isEmpty());
    }

    // ---------- getUserDetails(key, value) ----------

    @Test
    void getUserDetailsKeyValueVariant_successReturnsFirstContent() {
        when(cbExtServerProperties.getSbApiKey()).thenReturn("apikey");
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put(Constants.USER_ID, "u1");
        Map<String, Object> responseObj = new HashMap<>();
        responseObj.put("content", Collections.singletonList(recordItem));
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, responseObj);
        Map<String, Object> response = new HashMap<>();
        response.put("responseCode", "OK");
        response.put("result", result);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(response);

        Map<String, Object> out = service.getUserDetails(Constants.EMAIL, "a@b.com");

        assertEquals("u1", out.get(Constants.USER_ID));
    }

    @Test
    void getUserDetailsKeyValueVariant_notOkReturnsNull() {
        when(cbExtServerProperties.getSbApiKey()).thenReturn("apikey");
        Map<String, Object> response = new HashMap<>();
        response.put("responseCode", "FAILED");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(response);

        assertEquals(null, service.getUserDetails(Constants.EMAIL, "a@b.com"));
    }

    @Test
    void getUserDetailsKeyValueVariant_exceptionThrowsApplicationLogicError() {
        when(cbExtServerProperties.getSbApiKey()).thenReturn("apikey");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenThrow(new RuntimeException("down"));

        assertThrows(ApplicationLogicError.class, () -> service.getUserDetails(Constants.EMAIL, "a@b.com"));
    }

    // ---------- selfRegisterUser / customRegisterUser ----------

    @Test
    void selfRegisterUser_successFlow() {
        when(cbExtServerProperties.getSelfRegistrationUserEndpointUrl()).thenReturn("/self");
        Map<String, Object> createResult = new HashMap<>();
        createResult.put(Constants.USER_ID, "u1");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/self"), any(), any()))
                .thenReturn(okResponse(createResult));

        Map<String, Object> readDataResponse = new HashMap<>();
        readDataResponse.put(Constants.USER_NAME, "john123");
        readDataResponse.put(Constants.ROOT_ORG_ID, "org1");
        Map<String, Object> readDataResult = new HashMap<>();
        readDataResult.put(Constants.RESPONSE, readDataResponse);
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESULT, readDataResult);
        when(cbExtServerProperties.getLmsUserReadPath()).thenReturn("/read/");
        when(outboundRequestHandlerService.fetchUsingGetWithHeadersProfile(anyString(), anyMap())).thenReturn(readData);

        when(cbExtServerProperties.getLmsUserUpdatePrivatePath()).thenReturn("/update");
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), any()))
                .thenReturn(failResponse());

        boolean out = service.selfRegisterUser(validUserRegistration());

        assertFalse(out); // updateUser fails here, but flow executed end to end
    }

    @Test
    void selfRegisterUser_apiFailureReturnsFalse() {
        when(cbExtServerProperties.getSelfRegistrationUserEndpointUrl()).thenReturn("/self");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/self"), any(), any()))
                .thenReturn(failResponse());

        assertFalse(service.selfRegisterUser(validUserRegistration()));
    }

    @Test
    void selfRegisterUser_exceptionReturnsFalse() {
        when(cbExtServerProperties.getSelfRegistrationUserEndpointUrl()).thenReturn("/self");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/self"), any(), any()))
                .thenThrow(new RuntimeException("down"));

        assertFalse(service.selfRegisterUser(validUserRegistration()));
    }

    @Test
    void customRegisterUser_successFlow() {
        when(cbExtServerProperties.getCustomRegistrationUserEndpointUrl()).thenReturn("/custom");
        Map<String, Object> createResult = new HashMap<>();
        createResult.put(Constants.USER_ID, "u1");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/custom"), any(), any()))
                .thenReturn(okResponse(createResult));

        Map<String, Object> readDataResponse = new HashMap<>();
        readDataResponse.put(Constants.USER_NAME, "john123");
        readDataResponse.put(Constants.ROOT_ORG_ID, "org1");
        Map<String, Object> readDataResult = new HashMap<>();
        readDataResult.put(Constants.RESPONSE, readDataResponse);
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESULT, readDataResult);
        when(cbExtServerProperties.getLmsUserReadPath()).thenReturn("/read/");
        when(outboundRequestHandlerService.fetchUsingGetWithHeadersProfile(anyString(), anyMap())).thenReturn(readData);

        when(cbExtServerProperties.getLmsUserUpdatePrivatePath()).thenReturn("/update");
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/update"), any(), any()))
                .thenReturn(failResponse());

        boolean out = service.customRegisterUser(validUserRegistration());

        assertFalse(out); // updateUser fails here, but flow executed end to end
    }

    @Test
    void customRegisterUser_apiFailureReturnsFalse() {
        when(cbExtServerProperties.getCustomRegistrationUserEndpointUrl()).thenReturn("/custom");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/custom"), any(), any()))
                .thenReturn(failResponse());

        assertFalse(service.customRegisterUser(validUserRegistration()));
    }

    @Test
    void customRegisterUser_exceptionReturnsFalse() {
        when(cbExtServerProperties.getCustomRegistrationUserEndpointUrl()).thenReturn("/custom");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/custom"), any(), any()))
                .thenThrow(new RuntimeException("down"));

        assertFalse(service.customRegisterUser(validUserRegistration()));
    }

    // ---------- emailValidation / isApprovedDomains ----------

    @Test
    void emailValidation_invalidFormatReturnsMessage() {
        when(cbExtServerProperties.getInvalidEmailMessage()).thenReturn("invalid email");

        String out = service.emailValidation("not-an-email", true);

        assertEquals("invalid email", out);
    }

    @Test
    void emailValidation_validNoDomainValidationReturnsEmpty() {
        String out = service.emailValidation("john@example.com", false);

        assertEquals("", out);
    }

    @Test
    void emailValidation_validDomainApprovedReturnsEmpty() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_MASTER_DATA), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(new HashMap<>()));

        String out = service.emailValidation("john@example.com", true);

        assertEquals("", out);
    }

    @Test
    void emailValidation_validDomainNotApprovedReturnsMessage() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_MASTER_DATA), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());
        when(cbExtServerProperties.getEmailDomainNotAllowedMessage()).thenReturn("domain not allowed");

        String out = service.emailValidation("john@example.com", true);

        assertEquals("domain not allowed", out);
    }

    @Test
    void isApprovedDomains_trueAndFalse() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(new HashMap<>()));
        assertTrue(service.isApprovedDomains("example.com", Constants.USER_REGISTRATION_DOMAIN));

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());
        assertFalse(service.isApprovedDomains("example.com", Constants.USER_REGISTRATION_DOMAIN));
    }

    // ---------- recommendContent ----------

    private Map<String, Object> recommendRequest(List<Map<String, Object>> recipients, boolean withCourseLink) {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.COURSE_ID, "course1");
        requestData.put(Constants.COURSE_NAME, "Course One");
        requestData.put(Constants.COURSE_POSTER_IMAGE_URL, "http://img");
        requestData.put(Constants.COURSE_PROVIDER, "providerA");
        requestData.put(Constants.PRIMARY_CATEGORY, "Course");
        requestData.put(Constants.RECIPIENTS, recipients);
        if (withCourseLink) {
            requestData.put(Constants.COURSE_LINK, "/course/link");
        }
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);
        return request;
    }

    private List<Map<String, Object>> recipientsList(String... userIdsAndEmails) {
        List<Map<String, Object>> list = new ArrayList<>();
        for (int i = 0; i + 1 < userIdsAndEmails.length; i += 2) {
            Map<String, Object> m = new HashMap<>();
            m.put(Constants.USER_ID, userIdsAndEmails[i]);
            m.put(Constants.EMAIL, userIdsAndEmails[i + 1]);
            list.add(m);
        }
        return list;
    }

    @Test
    void recommendContent_invalidUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.recommendContent("token", recommendRequest(recipientsList("u2", "b@c.com"), false));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void recommendContent_missingFieldsReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("u1");
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.RECIPIENTS, recipientsList("u2", "b@c.com"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        SBApiResponse response = service.recommendContent("token", request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains("Missing Params"));
    }

    @Test
    void recommendContent_emptyRequestObjectReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("u1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.recommendContent("token", request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains("Request object is empty"));
    }

    @Test
    void recommendContent_missingRecipientsOnlyReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("u1");
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.COURSE_ID, "course1");
        requestData.put(Constants.COURSE_NAME, "Course One");
        requestData.put(Constants.COURSE_POSTER_IMAGE_URL, "http://img");
        requestData.put(Constants.COURSE_PROVIDER, "providerA");
        requestData.put(Constants.PRIMARY_CATEGORY, "Course");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        SBApiResponse response = service.recommendContent("token", request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().contains(Constants.RECIPIENTS));
    }

    @Test
    void recommendContent_tooManyRecipientsReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("u1");
        List<Map<String, Object>> recipients = new ArrayList<>();
        for (int i = 0; i < 31; i++) {
            Map<String, Object> m = new HashMap<>();
            m.put(Constants.USER_ID, "u" + i);
            m.put(Constants.EMAIL, "u" + i + "@b.com");
            recipients.add(m);
        }

        SBApiResponse response = service.recommendContent("token", recommendRequest(recipients, false));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Failed due to Maximum email limit reached", response.getParams().getErrmsg());
    }

    @Test
    void recommendContent_blankRecipientEmailReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("u1");
        List<Map<String, Object>> recipients = new ArrayList<>();
        Map<String, Object> m = new HashMap<>();
        m.put(Constants.USER_ID, "u2");
        recipients.add(m);

        SBApiResponse response = service.recommendContent("token", recommendRequest(recipients, false));

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void recommendContent_userDoesNotExistReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("u1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());

        SBApiResponse response = service.recommendContent("token", recommendRequest(recipientsList("u2", "b@c.com"), false));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals("User Does not Exist", response.getParams().getErrmsg());
    }

    private void stubValidUserLookup() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("u1");
        Map<String, Object> userDetails = new HashMap<>();
        userDetails.put(Constants.FIRSTNAME, "John");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.USER), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(userDetails));
    }

    @Test
    void recommendContent_successNoNotificationsWhenNoEmailsAndNoOtherUsers() {
        stubValidUserLookup();
        when(cbExtServerProperties.getDomainUrl()).thenReturn("http://domain");
        Map<String, Object> searchResp = new HashMap<>();
        searchResp.put("responseCode", "FAILED");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/user/search"), any(), anyMap()))
                .thenReturn(searchResp);
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(Collections.emptyMap());

        List<Map<String, Object>> recipients = recipientsList("u1", "a@b.com");
        SBApiResponse response = service.recommendContent("token", recommendRequest(recipients, true));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(notificationTriggerService, never()).triggerNotification(anyString(), anyString(), anyList(), anyString(), anyString(), anyMap());
    }

    @Test
    void recommendContent_fullSuccessWithEmailNotificationAndTrigger() {
        stubValidUserLookup();
        when(cbExtServerProperties.getCourseLinkUrl()).thenReturn("http://course/");

        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, "found@b.com");
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> responseObj = new HashMap<>();
        responseObj.put(Constants.CONTENT, Collections.singletonList(content));
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, responseObj);
        Map<String, Object> searchResp = new HashMap<>();
        searchResp.put(Constants.RESPONSE_CODE, Constants.OK);
        searchResp.put(Constants.RESULT, result);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/user/search"), any(), anyMap()))
                .thenReturn(searchResp);

        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(Collections.emptyMap());

        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_EMAIL_TEMPLATE), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());
        when(cbExtServerProperties.getRecommendContentTemplate()).thenReturn("template1");
        when(cbExtServerProperties.getSupportEmail()).thenReturn("support@b.com");
        when(cbExtServerProperties.getNotifyServiceHost()).thenReturn("http://notify");
        when(cbExtServerProperties.getNotifyServicePathAsync()).thenReturn("/send");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://notify/send"), any(), isNull()))
                .thenReturn(okResponse(null));

        List<Map<String, Object>> recipients = recipientsList("u2", "a@b.com");
        SBApiResponse response = service.recommendContent("token", recommendRequest(recipients, false));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(notificationTriggerService).triggerNotification(eq(Constants.CONTENT_SHARE), eq(Constants.ENGAGEMENT),
                eq(Collections.singletonList("u2")), eq("John"), eq("Course One"), anyMap());
    }

    private void stubEmailNotificationFlow(String htmlTemplate) {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, "found@b.com");
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.PROFILE_DETAILS, profileDetails);
        Map<String, Object> responseObj = new HashMap<>();
        responseObj.put(Constants.CONTENT, Collections.singletonList(content));
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, responseObj);
        Map<String, Object> searchResp = new HashMap<>();
        searchResp.put(Constants.RESPONSE_CODE, Constants.OK);
        searchResp.put(Constants.RESULT, result);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/user/search"), any(), anyMap()))
                .thenReturn(searchResp);

        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(Collections.emptyMap());

        Map<String, Object> templateRecord = new HashMap<>();
        templateRecord.put(Constants.TEMPLATE, htmlTemplate);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_EMAIL_TEMPLATE), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(templateRecord));
        when(cbExtServerProperties.getRecommendContentTemplate()).thenReturn("template1");
        when(cbExtServerProperties.getSupportEmail()).thenReturn("support@b.com");
        when(cbExtServerProperties.getNotifyServiceHost()).thenReturn("http://notify");
        when(cbExtServerProperties.getNotifyServicePathAsync()).thenReturn("/send");
    }

    @Test
    void recommendContent_emailTemplateRendersSuccessfully() {
        stubValidUserLookup();
        when(cbExtServerProperties.getCourseLinkUrl()).thenReturn("http://course/");
        stubEmailNotificationFlow("Hello ${user}, check out ${courseName}!");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://notify/send"), any(), isNull()))
                .thenReturn(okResponse(null));

        List<Map<String, Object>> recipients = recipientsList("u2", "a@b.com");
        SBApiResponse response = service.recommendContent("token", recommendRequest(recipients, false));

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void recommendContent_emailTemplateRenderFailureIsCaught() {
        stubValidUserLookup();
        when(cbExtServerProperties.getCourseLinkUrl()).thenReturn("http://course/");
        // Unbalanced Velocity directive forces a parse/render failure, exercised inside constructEmailTemplate's catch block
        stubEmailNotificationFlow("#if(true) unterminated directive");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://notify/send"), any(), isNull()))
                .thenReturn(okResponse(null));

        List<Map<String, Object>> recipients = recipientsList("u2", "a@b.com");
        SBApiResponse response = service.recommendContent("token", recommendRequest(recipients, false));

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void recommendContent_sendNotificationExceptionIsCaughtAndStillReturnsOk() {
        stubValidUserLookup();
        when(cbExtServerProperties.getCourseLinkUrl()).thenReturn("http://course/");
        stubEmailNotificationFlow("Hello ${user}");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://notify/send"), any(), isNull()))
                .thenThrow(new RuntimeException("notify service down"));

        List<Map<String, Object>> recipients = recipientsList("u2", "a@b.com");
        SBApiResponse response = service.recommendContent("token", recommendRequest(recipients, false));

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void recommendContent_safeUserIdsEmptyAfterFilterSkipsTrigger() {
        stubValidUserLookup();
        when(cbExtServerProperties.getCourseLinkUrl()).thenReturn("http://course/");
        Map<String, Object> searchResp = new HashMap<>();
        searchResp.put("responseCode", "FAILED");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/user/search"), any(), anyMap()))
                .thenReturn(searchResp);
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(Collections.emptyMap());

        // only recipient is the requesting user itself -> filtered out
        List<Map<String, Object>> recipients = recipientsList("u1", "a@b.com");
        SBApiResponse response = service.recommendContent("token", recommendRequest(recipients, false));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(notificationTriggerService, never()).triggerNotification(anyString(), anyString(), anyList(), anyString(), anyString(), anyMap());
    }

    @Test
    void recommendContent_languageMapMatchRebuildsLink() {
        stubValidUserLookup();
        when(cbExtServerProperties.getCourseLinkUrl()).thenReturn("http://course/");
        Map<String, Object> searchResp = new HashMap<>();
        searchResp.put("responseCode", "FAILED");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/user/search"), any(), anyMap()))
                .thenReturn(searchResp);

        Map<String, Object> langData = new HashMap<>();
        langData.put(Constants.ID, "ml-course-1");
        Map<String, Object> languageMapV1 = new HashMap<>();
        languageMapV1.put("en", langData);
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.LANGUAGE_MAP_V1, languageMapV1);
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(content);

        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.COURSE_ID, "course1");
        requestData.put(Constants.COURSE_NAME, "Course One");
        requestData.put(Constants.COURSE_POSTER_IMAGE_URL, "http://img");
        requestData.put(Constants.COURSE_PROVIDER, "providerA");
        requestData.put(Constants.PRIMARY_CATEGORY, "Course");
        requestData.put(Constants.RECIPIENTS, recipientsList("u1", "a@b.com"));
        requestData.put(Constants.LANGUAGE, "en");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        SBApiResponse response = service.recommendContent("token", request);

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void recommendContent_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("auth down"));

        SBApiResponse response = service.recommendContent("token", recommendRequest(recipientsList("u2", "b@c.com"), false));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- searchChatbotUser ----------

    @Test
    void searchChatbotUser_blankPhoneAndEmailReturnsBadRequest() {
        SBApiResponse response = service.searchChatbotUser(new HashMap<>());

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.PHONE_OR_EMAIL_REQUIRED, response.getParams().getErrmsg());
    }

    @Test
    void searchChatbotUser_exceptionReturnsInternalServerError() throws Exception {
        when(cbExtServerProperties.getSbEsUserProfileIndex()).thenReturn("idx");
        when(cbExtServerProperties.getSbEsProfileIndexType()).thenReturn("type");
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenThrow(new RuntimeException("es down"));
        when(cbExtServerProperties.getChatbotSearchSize()).thenReturn(1);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.MOBILE, "9876543210");

        SBApiResponse response = service.searchChatbotUser(request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void searchChatbotUser_phoneBranchFoundActiveUserWithPublicRoleReturnsOk() throws Exception {
        when(cbExtServerProperties.getSbEsUserProfileIndex()).thenReturn("idx");
        when(cbExtServerProperties.getSbEsProfileIndexType()).thenReturn("type");
        when(cbExtServerProperties.getChatbotSearchSize()).thenReturn(1);

        Map<String, Object> roleEntry = new HashMap<>();
        roleEntry.put(Constants.ROLE, Constants.PUBLIC);
        Map<String, Object> hitSource = new HashMap<>();
        hitSource.put(Constants.STATUS, 1);
        hitSource.put(Constants.MASKED_PHONE, "98******10");
        hitSource.put(Constants.MASKED_EMAIL, "j***@b.com");
        hitSource.put(Constants.ROLES, Collections.singletonList(roleEntry));

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(hitSource);
        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.getHits()).thenReturn(new SearchHit[]{hit});
        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.MOBILE, "9876543210");

        SBApiResponse response = service.searchChatbotUser(request);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(true, result.get(Constants.USER_ACTIVE));
        assertEquals(true, result.get(Constants.ROLE_AVAILABLE));
        assertEquals("98******10", result.get(Constants.MASKED_PHONE));
        assertEquals("j***@b.com", result.get(Constants.MASKED_EMAIL));
    }

    @Test
    void searchChatbotUser_emailBranchInactiveUserNoRolesReturnsOk() throws Exception {
        when(cbExtServerProperties.getSbEsUserProfileIndex()).thenReturn("idx");
        when(cbExtServerProperties.getSbEsProfileIndexType()).thenReturn("type");
        when(cbExtServerProperties.getChatbotSearchSize()).thenReturn(1);

        Map<String, Object> hitSource = new HashMap<>();
        hitSource.put(Constants.STATUS, 0);

        SearchHit hit = mock(SearchHit.class);
        when(hit.getSourceAsMap()).thenReturn(hitSource);
        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.getHits()).thenReturn(new SearchHit[]{hit});
        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.PROFILE_DETAILS_PRIMARY_EMAIL, "a@b.com");

        SBApiResponse response = service.searchChatbotUser(request);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(false, result.get(Constants.USER_ACTIVE));
        assertEquals(false, result.get(Constants.ROLE_AVAILABLE));
    }

    @Test
    void searchChatbotUser_noHitsReturnsNotFound() throws Exception {
        when(cbExtServerProperties.getSbEsUserProfileIndex()).thenReturn("idx");
        when(cbExtServerProperties.getSbEsProfileIndexType()).thenReturn("type");
        when(cbExtServerProperties.getChatbotSearchSize()).thenReturn(1);

        SearchHits searchHits = mock(SearchHits.class);
        when(searchHits.getHits()).thenReturn(new SearchHit[]{});
        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(indexerService.getEsResult(anyString(), anyString(), any(), any())).thenReturn(searchResponse);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.MOBILE, "9876543210");

        SBApiResponse response = service.searchChatbotUser(request);

        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
        assertEquals(Constants.USER_NOT_FOUND, response.getParams().getErrmsg());
    }
}
