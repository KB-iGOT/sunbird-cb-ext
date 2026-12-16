package org.sunbird.migrate.service.impl;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.multipart.MultipartFile;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.migrate.service.OrgHierarchyServiceClient;
import org.sunbird.org.util.ExcelUtil;
import org.sunbird.storage.service.StorageServiceImpl;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentCaptor.forClass;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserMigrationServiceImplTest {

    private static final String FRAMEWORK_ID = "root-org-1_org_hierarchy";
    private static final String ROOT_ORG_ID = "root-org-1";
    private static final String TOKEN_ORG_ID = "sub-org-1";
    private static final String ACCESS_TOKEN = "test-access-token";
    private static final String ORG_ID = "org-1";
    private static final String ORG_TYPE_FIELD = "orgType";
    private static final String ADMIN_ROLE = "MDO_ADMIN";

    private OrgHierarchyServiceClient orgHierarchyServiceClient;
    private CbExtServerProperties serverConfig;
    private CassandraOperation cassandraOperation;
    private AccessTokenValidator accessTokenValidator;
    private StorageServiceImpl storageService;
    private Producer kafkaProducer;
    private UserMigrationServiceImpl service;

    @BeforeEach
    void setUp() {
        orgHierarchyServiceClient = mock(OrgHierarchyServiceClient.class);
        serverConfig = mock(CbExtServerProperties.class);
        cassandraOperation = mock(CassandraOperation.class);
        accessTokenValidator = mock(AccessTokenValidator.class);
        storageService = mock(StorageServiceImpl.class);
        kafkaProducer = mock(Producer.class);
        service = new UserMigrationServiceImpl(orgHierarchyServiceClient);
        ReflectionTestUtils.setField(service, "serverConfig", serverConfig);
        ReflectionTestUtils.setField(service, "cassandraOperation", cassandraOperation);
        ReflectionTestUtils.setField(service, "accessTokenValidator", accessTokenValidator);
        ReflectionTestUtils.setField(service, "storageService", storageService);
        ReflectionTestUtils.setField(service, "kafkaProducer", kafkaProducer);
        ExcelUtil excelUtil = new ExcelUtil();
        ReflectionTestUtils.setField(excelUtil, "serverProperties", serverConfig);
        ReflectionTestUtils.setField(service, "excelUtil", excelUtil);

        when(serverConfig.getOrgTypeFieldNames()).thenReturn(Arrays.asList(ORG_TYPE_FIELD, Constants.MINISTRY_OR_STATE_TYPE));
        when(serverConfig.getBulkTransferAuthorizedRoles()).thenReturn(Collections.singletonList(ADMIN_ROLE));
        when(serverConfig.getOrgHierarchyColumnWidth()).thenReturn(5000);
        when(serverConfig.getBulkUserMigrationNoRestrictionRoles()).thenReturn(ADMIN_ROLE);
        when(serverConfig.getBulkUserMigrationRestrictionRoles()).thenReturn("STATE_ADMIN,MDO_LEADER");
    }

    private Map<String, Object> orgRecord(String orgType) {
        Map<String, Object> orgData = new HashMap<>();
        orgData.put(ORG_TYPE_FIELD, orgType);
        return orgData;
    }

    private Map<String, Object> orgRecordWithOnlyMinistryOrStateType(String orgType) {
        Map<String, Object> orgData = new HashMap<>();
        orgData.put(Constants.MINISTRY_OR_STATE_TYPE, orgType);
        return orgData;
    }

    @Test
    void getOrgList_noRestrictionRole_returnsWholeL0DataWithoutTokenOrgCheck() {
        when(serverConfig.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SPV_ADMIN");
        when(serverConfig.getBulkUserMigrationRestrictionRoles()).thenReturn("STATE_ADMIN,MDO_LEADER");
        List<Map<String, String>> wholeL0Data = Collections.singletonList(Collections.singletonMap("id", ROOT_ORG_ID));
        when(orgHierarchyServiceClient.fetchMasterData(ROOT_ORG_ID, ACCESS_TOKEN)).thenReturn(wholeL0Data);

        List<Map<String, String>> result = ReflectionTestUtils.invokeMethod(service, "getOrgList",
                FRAMEWORK_ID, TOKEN_ORG_ID, Collections.singletonList("SPV_ADMIN"), ACCESS_TOKEN);

        assertEquals(wholeL0Data, result);
        verify(orgHierarchyServiceClient).fetchMasterData(ROOT_ORG_ID, ACCESS_TOKEN);
    }

    @Test
    void getOrgList_restrictedRoleTokenOrgMatchesL0_delegatesToFilterSubtreeForRootOrgId() {
        when(serverConfig.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SPV_ADMIN");
        when(serverConfig.getBulkUserMigrationRestrictionRoles()).thenReturn("STATE_ADMIN,MDO_LEADER");
        List<Map<String, String>> wholeL0Data = Collections.singletonList(Collections.singletonMap("id", ROOT_ORG_ID));
        when(orgHierarchyServiceClient.fetchMasterData(ROOT_ORG_ID, ACCESS_TOKEN)).thenReturn(wholeL0Data);
        when(orgHierarchyServiceClient.filterSubtree(wholeL0Data, ROOT_ORG_ID)).thenReturn(wholeL0Data);

        List<Map<String, String>> result = ReflectionTestUtils.invokeMethod(service, "getOrgList",
                FRAMEWORK_ID, ROOT_ORG_ID, Collections.singletonList("STATE_ADMIN"), ACCESS_TOKEN);

        assertEquals(wholeL0Data, result);
        verify(orgHierarchyServiceClient).filterSubtree(wholeL0Data, ROOT_ORG_ID);
    }

    @Test
    void getOrgList_restrictedRoleTokenOrgIsDescendant_returnsFilteredSubtree() {
        when(serverConfig.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SPV_ADMIN");
        when(serverConfig.getBulkUserMigrationRestrictionRoles()).thenReturn("STATE_ADMIN,MDO_LEADER");
        List<Map<String, String>> wholeL0Data = Collections.singletonList(Collections.singletonMap("id", ROOT_ORG_ID));
        List<Map<String, String>> scopedData = Collections.singletonList(Collections.singletonMap("id", TOKEN_ORG_ID));
        when(orgHierarchyServiceClient.fetchMasterData(ROOT_ORG_ID, ACCESS_TOKEN)).thenReturn(wholeL0Data);
        when(orgHierarchyServiceClient.filterSubtree(wholeL0Data, TOKEN_ORG_ID)).thenReturn(scopedData);

        List<Map<String, String>> result = ReflectionTestUtils.invokeMethod(service, "getOrgList",
                FRAMEWORK_ID, TOKEN_ORG_ID, Collections.singletonList("MDO_LEADER"), ACCESS_TOKEN);

        assertEquals(scopedData, result);
        verify(orgHierarchyServiceClient).filterSubtree(wholeL0Data, TOKEN_ORG_ID);
    }

    @Test
    void getOrgList_unrecognizedRole_returnsEmptyList() {
        when(serverConfig.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SPV_ADMIN");
        when(serverConfig.getBulkUserMigrationRestrictionRoles()).thenReturn("STATE_ADMIN,MDO_LEADER");
        when(orgHierarchyServiceClient.fetchMasterData(ROOT_ORG_ID, ACCESS_TOKEN))
                .thenReturn(Collections.singletonList(Collections.singletonMap("id", ROOT_ORG_ID)));

        List<Map<String, String>> result = ReflectionTestUtils.invokeMethod(service, "getOrgList",
                FRAMEWORK_ID, TOKEN_ORG_ID, Collections.singletonList("SOME_OTHER_ROLE"), ACCESS_TOKEN);

        assertTrue(result.isEmpty());
    }

    @Test
    void hasAllowedRole_matchingRoleWithDifferentCaseAndWhitespace_returnsTrue() {
        boolean result = ReflectionTestUtils.invokeMethod(service, "hasAllowedRole",
                Arrays.asList("SOME_ROLE", " MDO_ADMIN "), Arrays.asList("mdo_admin", "mdo_leader"));

        assertTrue(result);
    }

    @Test
    void hasAllowedRole_noMatchingRole_returnsFalse() {
        boolean result = ReflectionTestUtils.invokeMethod(service, "hasAllowedRole",
                Arrays.asList("SOME_ROLE", "OTHER_ROLE"), Arrays.asList("mdo_admin", "mdo_leader"));

        assertFalse(result);
    }

    @Test
    void hasAllowedRole_emptyRoleLists_returnsFalse() {
        boolean result = ReflectionTestUtils.invokeMethod(service, "hasAllowedRole",
                Collections.emptyList(), Arrays.asList("mdo_admin"));

        assertFalse(result);
    }

    @Test
    void resolveOrgType_firstConfiguredFieldHasValidValue_returnsIt() {
        Map<String, Object> orgRecord = orgRecord(Constants.SPV_LOWER_CASE);

        String result = ReflectionTestUtils.invokeMethod(service, "resolveOrgType",
                orgRecord, Arrays.asList(ORG_TYPE_FIELD, Constants.MINISTRY_OR_STATE_TYPE));

        assertEquals(Constants.SPV_LOWER_CASE, result);
    }

    @Test
    void resolveOrgType_onlySecondConfiguredFieldHasValidValue_fallsBackToIt() {
        Map<String, Object> orgRecord = orgRecordWithOnlyMinistryOrStateType(Constants.STATE);

        String result = ReflectionTestUtils.invokeMethod(service, "resolveOrgType",
                orgRecord, Arrays.asList(ORG_TYPE_FIELD, Constants.MINISTRY_OR_STATE_TYPE));

        assertEquals(Constants.STATE, result);
    }

    @Test
    void resolveOrgType_noConfiguredFieldHasAValidValue_returnsNull() {
        Map<String, Object> orgRecord = orgRecord("department");

        String result = ReflectionTestUtils.invokeMethod(service, "resolveOrgType",
                orgRecord, Arrays.asList(ORG_TYPE_FIELD, Constants.MINISTRY_OR_STATE_TYPE));

        assertNull(result);
    }

    @Test
    void downloadBulkTransferSampleFile_allowedSpvAdmin_returnsExcelFile() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(Collections.singletonList(orgRecord(Constants.SPV_LOWER_CASE)));

        Map<String, Object> tokenPayload = new HashMap<>();
        tokenPayload.put(Constants.USER_ROLES_KEY, Collections.singletonList(ADMIN_ROLE));
        tokenPayload.put(Constants.ORG, ROOT_ORG_ID);
        when(accessTokenValidator.extractTokenPayload(ACCESS_TOKEN)).thenReturn(tokenPayload);

        when(serverConfig.getBulkTransferUserReferenceSheetName()).thenReturn("Reference");
        when(serverConfig.getBulkTransferUserReferenceHeaders()).thenReturn(new String[]{"H1", "H2"});
        when(serverConfig.getBulkTransferUserMasterDataSheetName()).thenReturn("MasterData");
        when(serverConfig.getBulkTransferUserMasterDataHeaders()).thenReturn(new String[]{"H1", "H2"});
        when(serverConfig.getBulkUserTransferMaxRows()).thenReturn(2);
        when(serverConfig.getBulkTransferUserFileName()).thenReturn("sample.xlsx");

        List<Map<String, String>> masterData = new ArrayList<>();
        Map<String, String> org = new HashMap<>();
        org.put(Constants.ID, "descendant-org-1");
        org.put(Constants.CHANNEL, "Descendant Org");
        masterData.add(org);
        when(orgHierarchyServiceClient.fetchMasterData(ROOT_ORG_ID, ACCESS_TOKEN)).thenReturn(masterData);

        ResponseEntity<ByteArrayResource> result =
                service.downloadBulkTransferSampleFile(ROOT_ORG_ID, ACCESS_TOKEN, FRAMEWORK_ID);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertNotNull(result.getBody());
        assertTrue(result.getBody().contentLength() > 0);
        verify(orgHierarchyServiceClient).fetchMasterData(ROOT_ORG_ID, ACCESS_TOKEN);
    }

    @Test
    void downloadBulkTransferSampleFile_primaryOrgTypeFieldEmptyButMinistryOrStateTypeSet_fallsBackAndReturnsExcelFile() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(Collections.singletonList(orgRecordWithOnlyMinistryOrStateType(Constants.SPV_LOWER_CASE)));

        Map<String, Object> tokenPayload = new HashMap<>();
        tokenPayload.put(Constants.USER_ROLES_KEY, Collections.singletonList(ADMIN_ROLE));
        tokenPayload.put(Constants.ORG, ROOT_ORG_ID);
        when(accessTokenValidator.extractTokenPayload(ACCESS_TOKEN)).thenReturn(tokenPayload);

        when(serverConfig.getBulkTransferUserReferenceSheetName()).thenReturn("Reference");
        when(serverConfig.getBulkTransferUserReferenceHeaders()).thenReturn(new String[]{"H1", "H2"});
        when(serverConfig.getBulkTransferUserMasterDataSheetName()).thenReturn("MasterData");
        when(serverConfig.getBulkTransferUserMasterDataHeaders()).thenReturn(new String[]{"H1", "H2"});
        when(serverConfig.getBulkUserTransferMaxRows()).thenReturn(2);
        when(serverConfig.getBulkTransferUserFileName()).thenReturn("sample.xlsx");
        when(orgHierarchyServiceClient.fetchMasterData(ROOT_ORG_ID, ACCESS_TOKEN)).thenReturn(Collections.emptyList());

        ResponseEntity<ByteArrayResource> result =
                service.downloadBulkTransferSampleFile(ROOT_ORG_ID, ACCESS_TOKEN, FRAMEWORK_ID);

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void bulkUploadUserTransferV2_allowedSpvAdmin_pushesKafkaMessageWithL0OrgId() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(Collections.singletonList(orgRecord(Constants.SPV_LOWER_CASE)));

        Map<String, Object> tokenPayload = new HashMap<>();
        tokenPayload.put(Constants.SUB, "actor:test-user-1");
        tokenPayload.put(Constants.USER_ROLES_KEY, Collections.singletonList(ADMIN_ROLE));
        when(accessTokenValidator.extractTokenPayload(ACCESS_TOKEN)).thenReturn(tokenPayload);

        MultipartFile file = mock(MultipartFile.class);
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        uploadResponse.getResult().put(Constants.NAME, "file.xlsx");
        uploadResponse.getResult().put(Constants.URL, "http://storage/file.xlsx");
        when(serverConfig.getOrgHierarchyBulkUploadContainerName()).thenReturn("org-hierarchy-bulk-upload");
        when(storageService.uploadFile(eq(file), anyString())).thenReturn(uploadResponse);

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap())).thenReturn(insertResponse);

        when(serverConfig.getOrgHierarchyUserBulkTransferTopicV2()).thenReturn("org-hierarchy-bulk-transfer-v2");

        SBApiResponse response = service.bulkUploadUserTransferV2(file, ROOT_ORG_ID, ACCESS_TOKEN, FRAMEWORK_ID, ORG_ID);

        assertEquals(HttpStatus.OK, response.getResponseCode());

        org.mockito.ArgumentCaptor<Map> messageCaptor = forClass(Map.class);
        verify(kafkaProducer).pushWithKey(eq("org-hierarchy-bulk-transfer-v2"), messageCaptor.capture(), eq(ROOT_ORG_ID));
        assertEquals(FRAMEWORK_ID, messageCaptor.getValue().get(Constants.FRAMEWORK_ID));
    }
}
