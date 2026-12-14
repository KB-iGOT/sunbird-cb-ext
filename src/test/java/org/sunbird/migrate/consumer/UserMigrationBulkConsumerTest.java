package org.sunbird.migrate.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.xssf.usermodel.XSSFSheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.config.PropertiesConfig;
import org.sunbird.migrate.service.OrgHierarchyServiceClient;
import org.sunbird.migrate.service.impl.UserMigrationServiceImpl;
import org.sunbird.profile.service.ProfileService;
import org.sunbird.storage.service.StorageServiceImpl;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserMigrationBulkConsumerTest {

    private static final String ROOT_ORG_ID = "root-org-1";
    private static final String TARGET_ORG_ID = "target-org-1";
    private static final String ACCESS_TOKEN = "test-access-token";
    private static final String FRAMEWORK_ID = "root-org-1_org_hierarchy";
    private static final String EMAIL_ID = "user@example.com";
    private static final int STATUS_COLUMN = 4;
    private static final int ERROR_COLUMN = 5;

    private OrgHierarchyServiceClient orgHierarchyServiceClient;
    private CbExtServerProperties serverProperties;
    private UserMigrationServiceImpl userMigrationService;
    private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    private ProfileService profileService;
    private PropertiesConfig configuration;
    private CassandraOperation cassandraOperation;
    private StorageServiceImpl storageService;
    private UserMigrationBulkConsumer consumer;

    @BeforeEach
    void setUp() {
        orgHierarchyServiceClient = mock(OrgHierarchyServiceClient.class);
        serverProperties = mock(CbExtServerProperties.class);
        userMigrationService = mock(UserMigrationServiceImpl.class);
        outboundRequestHandlerService = mock(OutboundRequestHandlerServiceImpl.class);
        profileService = mock(ProfileService.class);
        configuration = mock(PropertiesConfig.class);
        cassandraOperation = mock(CassandraOperation.class);
        storageService = mock(StorageServiceImpl.class);
        consumer = new UserMigrationBulkConsumer(orgHierarchyServiceClient);
        ReflectionTestUtils.setField(consumer, "serverProperties", serverProperties);
        ReflectionTestUtils.setField(consumer, "userMigrationService", userMigrationService);
        ReflectionTestUtils.setField(consumer, "outboundRequestHandlerService", outboundRequestHandlerService);
        ReflectionTestUtils.setField(consumer, "profileService", profileService);
        ReflectionTestUtils.setField(consumer, "configuration", configuration);
        ReflectionTestUtils.setField(consumer, "cassandraOperation", cassandraOperation);
        ReflectionTestUtils.setField(consumer, "storageService", storageService);
        ReflectionTestUtils.setField(consumer, "objectMapper", new ObjectMapper());
    }

    private Row buildRow(String emailId, String currentOrgName, String targetOrgName, String notifyUser) {
        XSSFWorkbook wb = new XSSFWorkbook();
        XSSFSheet sheet = wb.createSheet();
        Row row = sheet.createRow(1);
        row.createCell(0).setCellValue(emailId);
        row.createCell(1).setCellValue(currentOrgName);
        row.createCell(2).setCellValue(targetOrgName);
        row.createCell(3).setCellValue(notifyUser);
        return row;
    }

    private String rowStatus(Row row) {
        return row.getCell(STATUS_COLUMN).getStringCellValue();
    }

    private String rowError(Row row) {
        return row.getCell(ERROR_COLUMN).getStringCellValue();
    }

    @SuppressWarnings("unchecked")
    private void stubUserSearch(Map<String, Object> userRecord) {
        Map<String, Object> searchResponse = new HashMap<>();
        searchResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> result = new HashMap<>();
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.CONTENT, userRecord == null ? Collections.emptyList() : Collections.singletonList(userRecord));
        result.put(Constants.RESPONSE, response);
        searchResponse.put(Constants.RESULT, result);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), isNull()))
                .thenReturn(searchResponse);
    }

    @Test
    void initiateBulkUserTransferProcessV2_readsL0OrgIdFromFrameworkIdKey_andFetchesMasterData() throws Exception {
        when(orgHierarchyServiceClient.fetchMasterData(FRAMEWORK_ID, ACCESS_TOKEN)).thenReturn(Collections.emptyList());
        when(storageService.downloadFile(anyString(), anyString())).thenReturn(new SBApiResponse());

        Map<String, Object> message = new HashMap<>();
        message.put(Constants.IDENTIFIER, "identifier-1");
        message.put(Constants.ROOT_ORG_ID, ROOT_ORG_ID);
        message.put(Constants.FILE_NAME, "missing-file.xlsx");
        message.put(Constants.X_AUTH_TOKEN, ACCESS_TOKEN);
        message.put(Constants.FRAMEWORK_ID, FRAMEWORK_ID);
        String jsonMessage = new ObjectMapper().writeValueAsString(message);

        consumer.initiateBulkUserTransferProcessV2(jsonMessage);

        verify(orgHierarchyServiceClient).fetchMasterData(FRAMEWORK_ID, ACCESS_TOKEN);
    }

    @Test
    @SuppressWarnings("unchecked")
    void resolveOrgHierarchyContext_fetchesByL0OrgIdNotRootOrgId() {
        Map<String, String> l0Org = new HashMap<>();
        l0Org.put("id", FRAMEWORK_ID);
        l0Org.put("channel", "L0 Org");
        Map<String, String> currentOrg = new HashMap<>();
        currentOrg.put("id", ROOT_ORG_ID);
        currentOrg.put("channel", "Current Org");
        Map<String, String> childOrg = new HashMap<>();
        childOrg.put("id", "child-org-1");
        childOrg.put("channel", "Child Org");
        when(orgHierarchyServiceClient.fetchMasterData(FRAMEWORK_ID, ACCESS_TOKEN))
                .thenReturn(Arrays.asList(l0Org, currentOrg, childOrg));

        Map.Entry<Map<String, Set<String>>, Map<String, String>> context = ReflectionTestUtils.invokeMethod(
                consumer, "resolveOrgHierarchyContext", FRAMEWORK_ID, ROOT_ORG_ID, ACCESS_TOKEN);

        // fetched by frameworkId (the true L0), not by rootOrgId - the previous bug used rootOrgId here instead
        verify(orgHierarchyServiceClient).fetchMasterData(FRAMEWORK_ID, ACCESS_TOKEN);
        Map<String, String> orgIdToChannelMap = context.getValue();
        assertEquals("L0 Org", orgIdToChannelMap.get(FRAMEWORK_ID));
        assertEquals("Current Org", orgIdToChannelMap.get(ROOT_ORG_ID));
        assertEquals("Child Org", orgIdToChannelMap.get("child-org-1"));
        assertTrue(context.getKey().get(ROOT_ORG_ID).contains("child-org-1"));
        assertFalse(context.getKey().get(ROOT_ORG_ID).contains(ROOT_ORG_ID));
    }

    @Test
    void processRowWithStatusUpdateV2_missingEmail_marksRowFailedWithMissingRequiredFields() {
        Row row = buildRow("", "Current Org<" + ROOT_ORG_ID + ">", "Target Org<" + TARGET_ORG_ID + ">", "false");

        boolean success = ReflectionTestUtils.invokeMethod(consumer, "processRowWithStatusUpdateV2",
                row, Collections.emptyMap(), Collections.emptyMap(), ROOT_ORG_ID, ACCESS_TOKEN,
                Collections.emptyList(), STATUS_COLUMN, ERROR_COLUMN, new HashMap<>());

        assertFalse(success);
        assertEquals(Constants.FAILED_UPPERCASE, rowStatus(row));
        assertEquals(Constants.MISSING_REQUIRED_FIELDS, rowError(row));
    }

    @Test
    void processRowWithStatusUpdateV2_currentOrgDoesNotMatchRootOrgId_marksRowFailedWithOrganizationMismatch() {
        Row row = buildRow(EMAIL_ID, "Current Org<some-other-org>", "Target Org<" + TARGET_ORG_ID + ">", "false");

        boolean success = ReflectionTestUtils.invokeMethod(consumer, "processRowWithStatusUpdateV2",
                row, Collections.emptyMap(), Collections.emptyMap(), ROOT_ORG_ID, ACCESS_TOKEN,
                Collections.emptyList(), STATUS_COLUMN, ERROR_COLUMN, new HashMap<>());

        assertFalse(success);
        assertEquals(Constants.FAILED_UPPERCASE, rowStatus(row));
        assertEquals(Constants.ORGANIZATION_MISMATCH, rowError(row));
    }

    @Test
    void processRowWithStatusUpdateV2_currentOrgNotInHierarchy_marksRowFailedWithCurrentOrgNotFound() {
        Row row = buildRow(EMAIL_ID, "Current Org<" + ROOT_ORG_ID + ">", "Target Org<" + TARGET_ORG_ID + ">", "false");
        // rootOrgId isn't a key in orgIdToChannelMap - e.g. fetched hierarchy via frameworkId didn't contain it
        Map<String, String> orgIdToChannelMap = Collections.emptyMap();

        boolean success = ReflectionTestUtils.invokeMethod(consumer, "processRowWithStatusUpdateV2",
                row, Collections.emptyMap(), orgIdToChannelMap, ROOT_ORG_ID, ACCESS_TOKEN,
                Collections.emptyList(), STATUS_COLUMN, ERROR_COLUMN, new HashMap<>());

        assertFalse(success);
        assertEquals(Constants.FAILED_UPPERCASE, rowStatus(row));
        assertEquals(Constants.CURRENT_ORG_NOT_FOUND, rowError(row));
    }

    @Test
    void processRowWithStatusUpdateV2_roleNotPermittedForTransfer_marksRowFailedWithTransferNotAllowed() {
        Row row = buildRow(EMAIL_ID, "Current Org<" + ROOT_ORG_ID + ">", "Target Org<" + TARGET_ORG_ID + ">", "false");
        Map<String, String> orgIdToChannelMap = new HashMap<>();
        orgIdToChannelMap.put(ROOT_ORG_ID, "channel-1");
        orgIdToChannelMap.put(TARGET_ORG_ID, "channel-2");
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn("");

        boolean success = ReflectionTestUtils.invokeMethod(consumer, "processRowWithStatusUpdateV2",
                row, Collections.singletonMap(ROOT_ORG_ID, Collections.singleton(TARGET_ORG_ID)), orgIdToChannelMap,
                ROOT_ORG_ID, ACCESS_TOKEN, Collections.singletonList("SOME_UNCONFIGURED_ROLE"),
                STATUS_COLUMN, ERROR_COLUMN, new HashMap<>());

        assertFalse(success);
        assertEquals(Constants.FAILED_UPPERCASE, rowStatus(row));
        assertEquals(Constants.TRANSFER_NOT_ALLOWED, rowError(row));
    }

    @Test
    void processRowWithStatusUpdateV2_userNotFoundInCurrentOrg_marksRowFailedWithUserNotFound() {
        Row row = buildRow(EMAIL_ID, "Current Org<" + ROOT_ORG_ID + ">", "Target Org<" + TARGET_ORG_ID + ">", "false");
        Map<String, String> orgIdToChannelMap = new HashMap<>();
        orgIdToChannelMap.put(ROOT_ORG_ID, "channel-1");
        orgIdToChannelMap.put(TARGET_ORG_ID, "channel-2");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("MDO_LEADER");
        stubUserSearch(null);

        boolean success = ReflectionTestUtils.invokeMethod(consumer, "processRowWithStatusUpdateV2",
                row, Collections.singletonMap(ROOT_ORG_ID, Collections.singleton(TARGET_ORG_ID)), orgIdToChannelMap,
                ROOT_ORG_ID, ACCESS_TOKEN, Collections.singletonList("MDO_LEADER"),
                STATUS_COLUMN, ERROR_COLUMN, new HashMap<>());

        assertFalse(success);
        assertEquals(Constants.FAILED_UPPERCASE, rowStatus(row));
        assertEquals(Constants.USER_NOT_FOUND_IN_CURRENT_ORG, rowError(row));
    }

    @Test
    void processRowWithStatusUpdateV2_targetOrgNotFoundAnywhere_marksRowFailedWithTargetOrgNotFound() {
        Row row = buildRow(EMAIL_ID, "Current Org<" + ROOT_ORG_ID + ">", "Target Org<" + TARGET_ORG_ID + ">", "false");
        Map<String, String> orgIdToChannelMap = Collections.singletonMap(ROOT_ORG_ID, "channel-1");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("MDO_LEADER");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), any(), any()))
                .thenReturn(Collections.emptyList());
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, ROOT_ORG_ID);
        userRecord.put(Constants.USER_ID, "user-1");
        stubUserSearch(userRecord);

        boolean success = ReflectionTestUtils.invokeMethod(consumer, "processRowWithStatusUpdateV2",
                row, Collections.singletonMap(ROOT_ORG_ID, Collections.singleton(TARGET_ORG_ID)), orgIdToChannelMap,
                ROOT_ORG_ID, ACCESS_TOKEN, Collections.singletonList("MDO_LEADER"),
                STATUS_COLUMN, ERROR_COLUMN, new HashMap<>());

        assertFalse(success);
        assertEquals(Constants.FAILED_UPPERCASE, rowStatus(row));
        assertEquals(Constants.TARGET_ORG_NOT_FOUND, rowError(row));
    }

    @Test
    void processRowWithStatusUpdateV2_transferSucceeds_marksRowSuccess() {
        Row row = buildRow(EMAIL_ID, "Current Org<" + ROOT_ORG_ID + ">", "Target Org<" + TARGET_ORG_ID + ">", "false");
        Map<String, String> orgIdToChannelMap = new HashMap<>();
        orgIdToChannelMap.put(ROOT_ORG_ID, "channel-1");
        orgIdToChannelMap.put(TARGET_ORG_ID, "channel-2");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("MDO_LEADER");
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, ROOT_ORG_ID);
        userRecord.put(Constants.USER_ID, "user-1");
        stubUserSearch(userRecord);
        SBApiResponse migrateResponse = new SBApiResponse();
        migrateResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(profileService.migrateUser(any(), anyString(), any())).thenReturn(migrateResponse);

        boolean success = ReflectionTestUtils.invokeMethod(consumer, "processRowWithStatusUpdateV2",
                row, Collections.singletonMap(ROOT_ORG_ID, Collections.singleton(TARGET_ORG_ID)), orgIdToChannelMap,
                ROOT_ORG_ID, ACCESS_TOKEN, Collections.singletonList("MDO_LEADER"),
                STATUS_COLUMN, ERROR_COLUMN, new HashMap<>());

        assertTrue(success);
        assertEquals(Constants.SUCCESS_UPPERCASE, rowStatus(row));
    }

    @Test
    void processRowWithStatusUpdateV2_migrateUserCallUnsuccessful_marksRowFailedWithUserTransferFailed() {
        Row row = buildRow(EMAIL_ID, "Current Org<" + ROOT_ORG_ID + ">", "Target Org<" + TARGET_ORG_ID + ">", "false");
        Map<String, String> orgIdToChannelMap = new HashMap<>();
        orgIdToChannelMap.put(ROOT_ORG_ID, "channel-1");
        orgIdToChannelMap.put(TARGET_ORG_ID, "channel-2");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("MDO_LEADER");
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, ROOT_ORG_ID);
        userRecord.put(Constants.USER_ID, "user-1");
        stubUserSearch(userRecord);
        when(profileService.migrateUser(any(), anyString(), any())).thenReturn(null);

        boolean success = ReflectionTestUtils.invokeMethod(consumer, "processRowWithStatusUpdateV2",
                row, Collections.singletonMap(ROOT_ORG_ID, Collections.singleton(TARGET_ORG_ID)), orgIdToChannelMap,
                ROOT_ORG_ID, ACCESS_TOKEN, Collections.singletonList("MDO_LEADER"),
                STATUS_COLUMN, ERROR_COLUMN, new HashMap<>());

        assertFalse(success);
        assertEquals(Constants.FAILED_UPPERCASE, rowStatus(row));
        assertEquals(Constants.USER_TRANSFER_FAILED, rowError(row));
    }
}
