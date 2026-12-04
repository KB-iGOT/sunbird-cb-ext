package org.sunbird.migrate.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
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
import org.sunbird.core.config.PropertiesConfig;
import org.sunbird.core.producer.Producer;
import org.sunbird.migrate.util.OrganizationUtils;
import org.sunbird.org.util.ExcelUtil;
import org.sunbird.org.util.FrameworkUtil;
import org.sunbird.profile.service.ProfileService;
import org.sunbird.storage.service.StorageServiceImpl;
import org.sunbird.user.service.UserUtilityService;

import java.nio.file.AccessDeniedException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserMigrationServiceImplTest {

    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private CbExtServerProperties serverConfig;
    @Mock private PropertiesConfig propertiesConfig;
    @Mock private ProfileService profileService;
    @Mock private UserUtilityService userUtilityService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private ExcelUtil excelUtil;
    @Mock private OrganizationUtils organizationUtils;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private FrameworkUtil frameworkUtil;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private StorageServiceImpl storageService;
    @Mock private Producer kafkaProducer;

    private UserMigrationServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new UserMigrationServiceImpl(outboundRequestHandlerService, serverConfig, propertiesConfig,
                profileService, userUtilityService, cassandraOperation, new ObjectMapper(), excelUtil,
                organizationUtils, accessTokenValidator, frameworkUtil, redisCacheMgr, storageService, kafkaProducer);

        when(propertiesConfig.getLmsServiceHost()).thenReturn("http://lms");
        when(propertiesConfig.getLmsUserSearchEndPoint()).thenReturn("/search");
        when(serverConfig.getSbUrl()).thenReturn("http://sb");
        when(serverConfig.getSbAssignPublicRolePath()).thenReturn("/assignRole");
        when(serverConfig.getLmsUserMigratePath()).thenReturn("/migrate");
        when(serverConfig.getLmsDataSyncPath()).thenReturn("/sync");
        when(serverConfig.getCustodianOrgName()).thenReturn("custodianOrg");
        when(serverConfig.getCustodianOrgId()).thenReturn("custodianOrgId1");
    }

    private Map<String, Object> searchPage(List<Map<String, Object>> users) {
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.CONTENT, users);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, content);
        Map<String, Object> page = new HashMap<>();
        page.put(Constants.RESPONSE_CODE, Constants.OK);
        page.put(Constants.RESULT, result);
        return page;
    }

    private Map<String, Object> user(String userId, String rootOrgName) {
        Map<String, Object> user = new HashMap<>();
        user.put(Constants.USER_ID, userId);
        user.put("rootOrgName", rootOrgName);
        return user;
    }

    // ---------- migrateUsers ----------

    @Test
    void migrateUsers_noUsersFoundReturnsSuccess() {
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.emptyList()));

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        assertEquals(0, response.getResult().get("totalUsersProcessed"));
    }

    @Test
    void migrateUsers_maxRetriesExceededMarksPartialFailure() {
        Map<String, Object> malformed = new HashMap<>();
        malformed.put("someOtherKey", "noResponseCodeHere");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(malformed);

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getParams().getErrmsg());
    }

    @Test
    void migrateUsers_alreadyMigratedUserIsSkipped() {
        Map<String, Object> u = user("user1", "custodianOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get("alreadyMigratedUsers"));
        assertEquals(1, response.getResult().get("totalUsersProcessed"));
        assertEquals(0, response.getResult().get("usersMigratedSuccessfully"));
    }

    @Test
    void migrateUsers_executeMigrateUserFailureIncrementsFailedCount() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));
        // migrate patch call fails (null response => errMsg set)
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(null);

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get("usersFailedToMigrate"));
        assertNotNull(response.getParams().getErrmsg());
    }

    @Test
    void migrateUsers_successfulMigrationAssignsRoleAndIncrementsSuccess() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER, "{}");
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        Map<String, Object> updateOk = new HashMap<>();
        updateOk.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(updateOk);

        Map<String, Object> assignRoleOk = new HashMap<>();
        assignRoleOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignRole"), anyMap(), isNull()))
                .thenReturn(assignRoleOk);

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get("usersMigratedSuccessfully"));
        assertEquals(0, response.getResult().get("usersFailedToMigrate"));
    }

    @Test
    void migrateUsers_assignRoleFailureIncrementsFailedCount() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER, "{}");
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        Map<String, Object> updateOk = new HashMap<>();
        updateOk.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(updateOk);

        Map<String, Object> assignRoleFail = new HashMap<>();
        assignRoleFail.put(Constants.RESPONSE_CODE, "FAILED");
        assignRoleFail.put(Constants.ERROR_MESSAGE, "role assignment failed");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignRole"), anyMap(), isNull()))
                .thenReturn(assignRoleFail);

        SBApiResponse response = service.migrateUsers();

        assertEquals(1, response.getResult().get("usersFailedToMigrate"));
        assertEquals(0, response.getResult().get("usersMigratedSuccessfully"));
    }

    @Test
    void migrateUsers_profileUpdateFailureWhenNoUserDataFound() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(migrateOk);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.emptyList());

        // profileUpdateAfterNMUMigration returns a response with a null responseCode when no user
        // data is found, which causes an NPE in the caller and surfaces as an overall failure.
        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(1, response.getResult().get("totalUsersProcessed"));
    }

    @Test
    void migrateUsers_exceptionDuringProcessingReturnsInternalServerError() {
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenThrow(new RuntimeException("search service down"));

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- getCompleteFrameworkDataFromUtil / fetchCompleteFrameworkHierarchy ----------

    @Test
    void getCompleteFrameworkDataFromUtil_cacheHitReturnsCachedData() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn("{\"a\":1}");

        Map<String, Object> result = service.getCompleteFrameworkDataFromUtil("fwk1");

        assertNotNull(result);
        assertEquals(1, result.get("a"));
    }

    @Test
    void getCompleteFrameworkDataFromUtil_cacheMissFetchesAndCaches() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        Map<String, Object> frameworkResponse = new HashMap<>();
        frameworkResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(frameworkResponse);

        Map<String, Object> result = service.getCompleteFrameworkDataFromUtil("fwk1");

        assertEquals(frameworkResponse, result);
        verify(redisCacheMgr).putCache(anyString(), eq(frameworkResponse), org.mockito.ArgumentMatchers.anyInt());
    }

    @Test
    void getCompleteFrameworkDataFromUtil_failureReturnsNull() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(null);

        Map<String, Object> result = service.getCompleteFrameworkDataFromUtil("fwk1");

        assertEquals(null, result);
    }

    @Test
    void getCompleteFrameworkDataFromUtil_exceptionPropagates() {
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap()))
                .thenThrow(new RuntimeException("km service down"));

        assertThrows(RuntimeException.class, () -> service.getCompleteFrameworkDataFromUtil("fwk1"));
    }

    private Map<String, Object> buildFrameworkResponse() {
        Map<String, Object> term1Additional = new HashMap<>();
        term1Additional.put(Constants.ORG_ID, "org1");
        Map<String, Object> term1 = new HashMap<>();
        term1.put(Constants.ADDITIONAL_PROPERTIES, term1Additional);
        term1.put(Constants.NAME, "Org One");
        term1.put(Constants.CATEGORY, "root");

        Map<String, Object> assocAdditional = new HashMap<>();
        assocAdditional.put(Constants.ORG_ID, "org2");
        Map<String, Object> association = new HashMap<>();
        association.put(Constants.ADDITIONAL_PROPERTIES, assocAdditional);
        term1.put(Constants.ASSOCIATIONS, Collections.singletonList(association));

        Map<String, Object> term2Additional = new HashMap<>();
        term2Additional.put(Constants.ORG_ID, "org2");
        Map<String, Object> term2 = new HashMap<>();
        term2.put(Constants.ADDITIONAL_PROPERTIES, term2Additional);
        term2.put(Constants.NAME, "Org Two");
        term2.put(Constants.CATEGORY, "child");

        Map<String, Object> category = new HashMap<>();
        category.put(Constants.TERMS, Arrays.asList(term1, term2));

        Map<String, Object> framework = new HashMap<>();
        framework.put(Constants.CATEGORIES, Collections.singletonList(category));

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FRAMEWORK, framework);

        Map<String, Object> frameworkResponse = new HashMap<>();
        frameworkResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        frameworkResponse.put(Constants.RESULT, result);
        return frameworkResponse;
    }

    @Test
    void fetchCompleteFrameworkHierarchy_buildsHierarchyFromTerms() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(buildFrameworkResponse());

        List<Map<String, String>> hierarchy = service.fetchCompleteFrameworkHierarchy("fwk1");

        assertEquals(2, hierarchy.size());
    }

    // ---------- downloadBulkTransferSampleFile ----------

    @Test
    void downloadBulkTransferSampleFile_orgNotFoundReturnsForbidden() throws Exception {
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.emptyList());

        ResponseEntity<?> response = service.downloadBulkTransferSampleFile("root1", "token", "org1_org_hierarchy");

        assertEquals(HttpStatus.FORBIDDEN, response.getStatusCode());
    }

    @Test
    void downloadBulkTransferSampleFile_orgTypeNotFoundReturnsForbidden() throws Exception {
        Map<String, Object> orgRecord = new HashMap<>();
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        ResponseEntity<?> response = service.downloadBulkTransferSampleFile("root1", "token", "org1_org_hierarchy");

        assertEquals(HttpStatus.FORBIDDEN, response.getStatusCode());
    }

    @Test
    void downloadBulkTransferSampleFile_disallowedOrgTypeReturnsForbidden() throws Exception {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "school");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        ResponseEntity<?> response = service.downloadBulkTransferSampleFile("root1", "token", "org1_org_hierarchy");

        assertEquals(HttpStatus.FORBIDDEN, response.getStatusCode());
    }

    @Test
    void downloadBulkTransferSampleFile_ministryRoleDeniedReturnsForbidden() throws Exception {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "ministry");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("SOME_OTHER_ROLE"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);
        when(serverConfig.getBulkTransferAuthorizedRoles()).thenReturn(Collections.singletonList("ADMIN"));

        ResponseEntity<?> response = service.downloadBulkTransferSampleFile("root1", "token", "org1_org_hierarchy");

        assertEquals(HttpStatus.FORBIDDEN, response.getStatusCode());
    }

    @Test
    void downloadBulkTransferSampleFile_noMatchingRoleThrowsAccessDenied() {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("NON_MATCHING_ROLE"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);
        when(serverConfig.getBulkTransferAuthorizedRoles()).thenReturn(Collections.singletonList("ADMIN"));

        assertThrows(AccessDeniedException.class,
                () -> service.downloadBulkTransferSampleFile("root1", "token", "org1_org_hierarchy"));
    }

    @Test
    void downloadBulkTransferSampleFile_success() throws Exception {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        payload.put(Constants.ORG, "org1");
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);
        when(serverConfig.getBulkTransferAuthorizedRoles()).thenReturn(Collections.singletonList("ADMIN"));
        when(serverConfig.getBulkTransferUserReferenceSheetName()).thenReturn("Reference");
        when(serverConfig.getBulkTransferUserMasterDataSheetName()).thenReturn("Master");
        when(serverConfig.getBulkTransferUserReferenceHeaders()).thenReturn(new String[]{"Col1", "Col2"});
        when(serverConfig.getBulkTransferUserMasterDataHeaders()).thenReturn(new String[]{"Col1"});
        when(serverConfig.getBulkUserTransferMaxRows()).thenReturn(2);
        when(serverConfig.getBulkTransferUserFileName()).thenReturn("sample.xlsx");

        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(buildFrameworkResponse());

        ResponseEntity<?> response = service.downloadBulkTransferSampleFile("org1", "token", "org1_org_hierarchy");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void downloadBulkTransferSampleFile_exceptionDuringGenerationReturnsInternalServerError() throws Exception {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        payload.put(Constants.ORG, "org1");
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);
        when(serverConfig.getBulkTransferAuthorizedRoles()).thenReturn(Collections.singletonList("ADMIN"));
        when(serverConfig.getBulkTransferUserReferenceSheetName()).thenReturn("Reference");
        when(serverConfig.getBulkTransferUserMasterDataSheetName()).thenReturn("Master");

        when(redisCacheMgr.getCache(anyString())).thenThrow(new RuntimeException("cache down"));

        ResponseEntity<?> response = service.downloadBulkTransferSampleFile("org1", "token", "org1_org_hierarchy");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------- bulkUploadUserTransfer ----------

    private MockMultipartFile sampleFile() {
        return new MockMultipartFile("file", "data.xlsx", "application/octet-stream", new byte[]{1, 2, 3});
    }

    @Test
    void bulkUploadUserTransfer_blankUserIdReturnsBadRequest() {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "");
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        SBApiResponse response = service.bulkUploadUserTransfer(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void bulkUploadUserTransfer_orgNotFoundReturnsForbidden() {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.emptyList());

        SBApiResponse response = service.bulkUploadUserTransfer(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransfer_roleDeniedReturnsForbidden() {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("OTHER"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "ministry");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));
        when(serverConfig.getBulkTransferAuthorizedRoles()).thenReturn(Collections.singletonList("ADMIN"));

        SBApiResponse response = service.bulkUploadUserTransfer(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransfer_uploadFailureReturnsInternalServerError() throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        SBApiResponse failedUpload = new SBApiResponse();
        failedUpload.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failedUpload.getParams().setErrmsg("storage down");
        when(storageService.uploadFile(any(), anyString())).thenReturn(failedUpload);

        SBApiResponse response = service.bulkUploadUserTransfer(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransfer_insertFailureReturnsInternalServerError() throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.xlsx");
        successUpload.getResult().put(Constants.URL, "http://storage/data.xlsx");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(eq(Constants.DATABASE), eq(Constants.ORG_USER_BULK_TRANSFER_TABLE), anyMap()))
                .thenReturn(insertResponse);

        SBApiResponse response = service.bulkUploadUserTransfer(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransfer_success() throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        when(serverConfig.getOrgHierarchyBulkUploadContainerName()).thenReturn("container");
        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.xlsx");
        successUpload.getResult().put(Constants.URL, "http://storage/data.xlsx");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(eq(Constants.DATABASE), eq(Constants.ORG_USER_BULK_TRANSFER_TABLE), anyMap()))
                .thenReturn(insertResponse);
        when(serverConfig.getOrgHierarchyUserBulkTransferTopic()).thenReturn("bulk-transfer-topic");

        SBApiResponse response = service.bulkUploadUserTransfer(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(kafkaProducer).pushWithKey(eq("bulk-transfer-topic"), any(), eq("root1"));
    }

    @Test
    void bulkUploadUserTransfer_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.extractTokenPayload(anyString())).thenThrow(new RuntimeException("token invalid"));

        SBApiResponse response = service.bulkUploadUserTransfer(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- bulkUploadUserTransferV2 ----------

    @Test
    void bulkUploadUserTransferV2_success() throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        when(serverConfig.getOrgHierarchyBulkUploadContainerName()).thenReturn("container");
        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.xlsx");
        successUpload.getResult().put(Constants.URL, "http://storage/data.xlsx");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(eq(Constants.DATABASE), eq(Constants.ORG_USER_BULK_TRANSFER_TABLE), anyMap()))
                .thenReturn(insertResponse);
        when(serverConfig.getOrgHierarchyUserBulkTransferTopicV2()).thenReturn("bulk-transfer-topic-v2");

        SBApiResponse response = service.bulkUploadUserTransferV2(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer).pushWithKey(eq("bulk-transfer-topic-v2"), any(), eq("root1"));
    }

    @Test
    void bulkUploadUserTransferV2_blankUserIdReturnsBadRequest() {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "");
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        SBApiResponse response = service.bulkUploadUserTransferV2(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransferV2_orgTypeNotAllowedReturnsForbidden() {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "school");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        SBApiResponse response = service.bulkUploadUserTransferV2(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransferV2_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.extractTokenPayload(anyString())).thenThrow(new RuntimeException("token invalid"));

        SBApiResponse response = service.bulkUploadUserTransferV2(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- getBulkUploadDetailsForOrgDesignationMapping ----------

    @Test
    void getBulkUploadDetails_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "root1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void getBulkUploadDetails_unauthorizedOrgReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "someOtherOrg");
            info.put(Constants.CHANNEL, "someOtherChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(any(), any(), anyMap());
        when(serverConfig.getSpvChannelName()).thenReturn("spvChannel");

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "root1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
    }

    @Test
    void getBulkUploadDetails_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "root1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(any(), any(), anyMap());
        when(serverConfig.getSpvChannelName()).thenReturn("spvChannel");

        List<Map<String, Object>> records = new ArrayList<>();
        records.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.ORG_USER_BULK_TRANSFER_TABLE), anyMap(), eq(null)))
                .thenReturn(records);

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "root1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBulkUploadDetails_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "root1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- downloadFile ----------

    @Test
    void downloadFile_blankUserIdReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        ResponseEntity<?> response = service.downloadFile("report.xlsx", "root1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFile_unauthorizedOrgReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "someOtherOrg");
            info.put(Constants.CHANNEL, "someOtherChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(any(), any(), anyMap());
        when(serverConfig.getSpvChannelName()).thenReturn("spvChannel");

        ResponseEntity<?> response = service.downloadFile("report.xlsx", "root1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFile_missingLocalFileReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "root1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(any(), any(), anyMap());
        when(serverConfig.getSpvChannelName()).thenReturn("spvChannel");

        ResponseEntity<?> response = service.downloadFile("nonexistent-" + System.nanoTime() + ".xlsx", "root1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------- downloadBulkTransferSampleFile - token org descendant hierarchy ----------

    private void stubBulkTransferSheetConfig() {
        when(serverConfig.getBulkTransferUserReferenceSheetName()).thenReturn("Reference");
        when(serverConfig.getBulkTransferUserMasterDataSheetName()).thenReturn("Master");
        when(serverConfig.getBulkTransferUserReferenceHeaders()).thenReturn(new String[]{"Col1", "Col2"});
        when(serverConfig.getBulkTransferUserMasterDataHeaders()).thenReturn(new String[]{"Col1"});
        when(serverConfig.getBulkUserTransferMaxRows()).thenReturn(2);
        when(serverConfig.getBulkTransferUserFileName()).thenReturn("sample.xlsx");
    }

    @Test
    void downloadBulkTransferSampleFile_tokenOrgDescendantHierarchyFound() throws Exception {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        payload.put(Constants.ORG, "org2");
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);
        when(serverConfig.getBulkTransferAuthorizedRoles()).thenReturn(Collections.singletonList("ADMIN"));
        stubBulkTransferSheetConfig();

        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(buildFrameworkResponse());

        ResponseEntity<?> response = service.downloadBulkTransferSampleFile("org1", "token", "orgX_org_hierarchy");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void downloadBulkTransferSampleFile_tokenOrgNotFoundInFrameworkReturnsEmptyHierarchy() throws Exception {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        payload.put(Constants.ORG, "orgNotPresent");
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);
        when(serverConfig.getBulkTransferAuthorizedRoles()).thenReturn(Collections.singletonList("ADMIN"));
        stubBulkTransferSheetConfig();

        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(buildFrameworkResponse());

        ResponseEntity<?> response = service.downloadBulkTransferSampleFile("org1", "token", "orgX_org_hierarchy");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    // ---------- migrateUsers - profileUpdateAfterNMUMigration branch coverage ----------

    @Test
    void migrateUsers_profileDetailsEmptyStringCausesInternalServerError() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER, "");
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(1, response.getResult().get("totalUsersProcessed"));
    }

    @Test
    void migrateUsers_malformedProfileDetailsJsonCausesInternalServerError() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER, "not-a-valid-json");
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(1, response.getResult().get("totalUsersProcessed"));
    }

    @Test
    void migrateUsers_updateDBFailureTriggersPatchFailedBranch() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER, "{}");
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        Map<String, Object> updateFail = new HashMap<>();
        updateFail.put(Constants.RESPONSE, "FAILED");
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(updateFail);

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get("usersFailedToMigrate"));
        assertEquals(0, response.getResult().get("usersMigratedSuccessfully"));
    }

    @Test
    void migrateUsers_successWithExistingEmploymentAndProfessionalDetails() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER,
                "{\"employmentDetails\":{\"existingKey\":\"existingVal\"},\"professionalDetails\":[{\"id\":\"old\"}]}");
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        Map<String, Object> updateOk = new HashMap<>();
        updateOk.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(updateOk);

        Map<String, Object> assignRoleOk = new HashMap<>();
        assignRoleOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignRole"), anyMap(), isNull()))
                .thenReturn(assignRoleOk);

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get("usersMigratedSuccessfully"));
        assertEquals(0, response.getResult().get("usersFailedToMigrate"));
    }

    // ---------- additional coverage ----------

    @Test
    void migrateUsers_nullRootOrgNameSkipsUser() {
        Map<String, Object> u = new HashMap<>();
        u.put(Constants.USER_ID, "user1");
        u.put("rootOrgName", null);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get("totalUsersProcessed"));
        assertEquals(0, response.getResult().get("alreadyMigratedUsers"));
        assertEquals(0, response.getResult().get("usersMigratedSuccessfully"));
    }

    @Test
    void migrateUsers_emptySearchResponseMapTreatedAsMalformed() {
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(new HashMap<>())
                .thenReturn(searchPage(Collections.emptyList()));

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(0, response.getResult().get("totalUsersProcessed"));
    }

    @Test
    void migrateUsers_interruptedThreadDuringRetryDelayHitsMaxRetries() {
        Map<String, Object> malformed = new HashMap<>();
        malformed.put("someOtherKey", "noResponseCodeHere");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(malformed);

        Thread.currentThread().interrupt();
        try {
            SBApiResponse response = service.migrateUsers();

            assertEquals(HttpStatus.OK, response.getResponseCode());
            assertNotNull(response.getParams().getErrmsg());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void migrateUsers_executeMigrateUserNonNullFailureExtractsErrorMessage() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        Map<String, Object> migrateParams = new HashMap<>();
        migrateParams.put(Constants.ERROR_MESSAGE, "migrate service rejected request");
        Map<String, Object> migrateFail = new HashMap<>();
        migrateFail.put(Constants.RESPONSE_CODE, "FAILED");
        migrateFail.put(Constants.PARAMS, migrateParams);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(migrateFail);

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get("usersFailedToMigrate"));
        assertNotNull(response.getParams().getErrmsg());
    }

    @Test
    void migrateUsers_cassandraUpdateRecordThrowsExceptionCausesInternalServerError() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER, "{}");
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get("usersFailedToMigrate"));
    }

    @Test
    void migrateUsers_updateDBResponseNullTreatedAsSuccess() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER, "{}");
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(null);

        Map<String, Object> assignRoleOk = new HashMap<>();
        assignRoleOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignRole"), anyMap(), isNull()))
                .thenReturn(assignRoleOk);

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get("usersMigratedSuccessfully"));
    }

    @Test
    void migrateUsers_emptyProfessionalDetailsListCreatesNewEntry() {
        Map<String, Object> u = user("user1", "otherOrg");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), anyMap(), isNull()))
                .thenReturn(searchPage(Collections.singletonList(u)))
                .thenReturn(searchPage(Collections.emptyList()));

        Map<String, Object> migrateOk = new HashMap<>();
        migrateOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(eq("http://sb/migrate"), anyMap(), isNull()))
                .thenReturn(migrateOk);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.PROFILE_DETAILS_LOWER, "{\"professionalDetails\":[]}");
        userRecord.put(Constants.ROOT_ORG_ID, "org1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(userRecord));

        Map<String, Object> updateOk = new HashMap<>();
        updateOk.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(updateOk);

        Map<String, Object> assignRoleOk = new HashMap<>();
        assignRoleOk.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://sb/assignRole"), anyMap(), isNull()))
                .thenReturn(assignRoleOk);

        SBApiResponse response = service.migrateUsers();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get("usersMigratedSuccessfully"));
    }

    @Test
    void getCompleteFrameworkDataFromUtil_nonOkResponseCodeReturnsNull() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        Map<String, Object> frameworkResponse = new HashMap<>();
        frameworkResponse.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(frameworkResponse);

        Map<String, Object> result = service.getCompleteFrameworkDataFromUtil("fwk1");

        assertNull(result);
    }

    @Test
    void getCompleteFrameworkDataFromUtil_cachedNullStringTreatedAsCacheMiss() throws Exception {
        when(redisCacheMgr.getCache(anyString())).thenReturn(Constants.NULL_STRING);
        Map<String, Object> frameworkResponse = new HashMap<>();
        frameworkResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(frameworkResponse);

        Map<String, Object> result = service.getCompleteFrameworkDataFromUtil("fwk1");

        assertEquals(frameworkResponse, result);
    }

    @Test
    void extractOrgId_missingAdditionalPropertiesSkipsTerm() throws Exception {
        Map<String, Object> termWithoutAdditionalProperties = new HashMap<>();
        termWithoutAdditionalProperties.put(Constants.NAME, "No Org Term");
        termWithoutAdditionalProperties.put(Constants.CATEGORY, "root");

        Map<String, Object> category = new HashMap<>();
        category.put(Constants.TERMS, Collections.singletonList(termWithoutAdditionalProperties));

        Map<String, Object> framework = new HashMap<>();
        framework.put(Constants.CATEGORIES, Collections.singletonList(category));

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FRAMEWORK, framework);

        Map<String, Object> frameworkResponse = new HashMap<>();
        frameworkResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        frameworkResponse.put(Constants.RESULT, result);

        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(frameworkResponse);

        List<Map<String, String>> hierarchy = service.fetchCompleteFrameworkHierarchy("fwk1");

        assertEquals(0, hierarchy.size());
    }

    @Test
    void downloadBulkTransferSampleFile_tokenOrgWithDescendantAddsDescendantToHierarchy() throws Exception {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        payload.put(Constants.ORG, "org1");
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);
        when(serverConfig.getBulkTransferAuthorizedRoles()).thenReturn(Collections.singletonList("ADMIN"));
        stubBulkTransferSheetConfig();

        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(buildFrameworkResponse());

        ResponseEntity<?> response = service.downloadBulkTransferSampleFile("org1", "token", "orgX_org_hierarchy");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    private Map<String, Object> buildCyclicFrameworkResponse() {
        Map<String, Object> term1Additional = new HashMap<>();
        term1Additional.put(Constants.ORG_ID, "org1");
        Map<String, Object> term1 = new HashMap<>();
        term1.put(Constants.ADDITIONAL_PROPERTIES, term1Additional);
        term1.put(Constants.NAME, "Org One");
        term1.put(Constants.CATEGORY, "root");

        Map<String, Object> assoc1Additional = new HashMap<>();
        assoc1Additional.put(Constants.ORG_ID, "org2");
        Map<String, Object> association1 = new HashMap<>();
        association1.put(Constants.ADDITIONAL_PROPERTIES, assoc1Additional);
        term1.put(Constants.ASSOCIATIONS, Collections.singletonList(association1));

        Map<String, Object> term2Additional = new HashMap<>();
        term2Additional.put(Constants.ORG_ID, "org2");
        Map<String, Object> term2 = new HashMap<>();
        term2.put(Constants.ADDITIONAL_PROPERTIES, term2Additional);
        term2.put(Constants.NAME, "Org Two");
        term2.put(Constants.CATEGORY, "child");

        Map<String, Object> assoc2Additional = new HashMap<>();
        assoc2Additional.put(Constants.ORG_ID, "org1");
        Map<String, Object> association2 = new HashMap<>();
        association2.put(Constants.ADDITIONAL_PROPERTIES, assoc2Additional);
        term2.put(Constants.ASSOCIATIONS, Collections.singletonList(association2));

        Map<String, Object> category = new HashMap<>();
        category.put(Constants.TERMS, Arrays.asList(term1, term2));

        Map<String, Object> framework = new HashMap<>();
        framework.put(Constants.CATEGORIES, Collections.singletonList(category));

        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FRAMEWORK, framework);

        Map<String, Object> frameworkResponse = new HashMap<>();
        frameworkResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        frameworkResponse.put(Constants.RESULT, result);
        return frameworkResponse;
    }

    @Test
    void downloadBulkTransferSampleFile_cyclicHierarchyAvoidsInfiniteLoop() throws Exception {
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        payload.put(Constants.ORG, "org1");
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);
        when(serverConfig.getBulkTransferAuthorizedRoles()).thenReturn(Collections.singletonList("ADMIN"));
        stubBulkTransferSheetConfig();

        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(outboundRequestHandlerService.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(buildCyclicFrameworkResponse());

        ResponseEntity<?> response = service.downloadBulkTransferSampleFile("org1", "token", "orgX_org_hierarchy");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void bulkUploadUserTransfer_orgTypeEmptyReturnsForbidden() {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        SBApiResponse response = service.bulkUploadUserTransfer(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransfer_disallowedOrgTypeReturnsForbidden() {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "school");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        SBApiResponse response = service.bulkUploadUserTransfer(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransferV2_orgNotFoundReturnsForbidden() {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.emptyList());

        SBApiResponse response = service.bulkUploadUserTransferV2(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransferV2_orgTypeEmptyReturnsForbidden() {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        SBApiResponse response = service.bulkUploadUserTransferV2(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransferV2_roleDeniedReturnsForbidden() {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("OTHER"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "ministry");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));
        when(serverConfig.getBulkTransferAuthorizedRoles()).thenReturn(Collections.singletonList("ADMIN"));

        SBApiResponse response = service.bulkUploadUserTransferV2(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransferV2_uploadFailureReturnsInternalServerError() throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        SBApiResponse failedUpload = new SBApiResponse();
        failedUpload.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        failedUpload.getParams().setErrmsg("storage down");
        when(storageService.uploadFile(any(), anyString())).thenReturn(failedUpload);

        SBApiResponse response = service.bulkUploadUserTransferV2(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void bulkUploadUserTransferV2_insertFailureReturnsInternalServerError() throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put(Constants.SUB, "domain:user1");
        payload.put(Constants.USER_ROLES_KEY, Collections.singletonList("ADMIN"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put("orgType", "spv");
        when(serverConfig.getOrgTypeFieldName()).thenReturn("orgType");
        when(cassandraOperation.getRecordsByProperties(eq(Constants.DATABASE), eq(Constants.ORGANISATION), anyMap(), eq(null)))
                .thenReturn(Collections.singletonList(orgRecord));

        SBApiResponse successUpload = new SBApiResponse();
        successUpload.setResponseCode(HttpStatus.OK);
        successUpload.getResult().put(Constants.NAME, "data.xlsx");
        successUpload.getResult().put(Constants.URL, "http://storage/data.xlsx");
        when(storageService.uploadFile(any(), anyString())).thenReturn(successUpload);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(eq(Constants.DATABASE), eq(Constants.ORG_USER_BULK_TRANSFER_TABLE), anyMap()))
                .thenReturn(insertResponse);

        SBApiResponse response = service.bulkUploadUserTransferV2(sampleFile(), "root1", "token", "fwk1", "org1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void getBulkUploadDetails_nullBulkUploadListReturnsZeroCount() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "root1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(any(), any(), anyMap());
        when(serverConfig.getSpvChannelName()).thenReturn("spvChannel");

        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.ORG_USER_BULK_TRANSFER_TABLE), anyMap(), eq(null)))
                .thenReturn(null);

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "root1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(0, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getBulkUploadDetails_userInfoMapEmptyReturnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        // userUtilityService leaves the userInfoMap empty (user not found in DB)

        SBApiResponse response = service.getBulkUploadDetailsForOrgDesignationMapping("org1", "root1", "token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
    }

    @Test
    void downloadFile_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        org.mockito.Mockito.doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, "root1");
            info.put(Constants.CHANNEL, "spvChannel");
            userInfoMap.put("user1", info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(any(), any(), anyMap());
        when(serverConfig.getSpvChannelName()).thenReturn("spvChannel");

        String fileName = "download-test-" + System.nanoTime() + ".xlsx";
        java.nio.file.Path tmpPath = java.nio.file.Paths.get(Constants.LOCAL_BASE_PATH + fileName);
        java.nio.file.Files.createDirectories(tmpPath.getParent());
        java.nio.file.Files.write(tmpPath, new byte[]{1, 2, 3});

        try {
            ResponseEntity<?> response = service.downloadFile(fileName, "root1", "token");

            assertEquals(HttpStatus.OK, response.getStatusCode());
            assertNotNull(response.getBody());
        } finally {
            java.nio.file.Files.deleteIfExists(tmpPath);
        }
    }
}
