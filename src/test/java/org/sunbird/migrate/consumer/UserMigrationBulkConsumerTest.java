package org.sunbird.migrate.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.xssf.usermodel.XSSFSheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.config.PropertiesConfig;
import org.sunbird.migrate.service.impl.UserMigrationServiceImpl;
import org.sunbird.profile.service.ProfileService;
import org.sunbird.storage.service.StorageServiceImpl;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserMigrationBulkConsumerTest {

    @Mock private UserMigrationServiceImpl userMigrationService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private StorageServiceImpl storageService;
    @Mock private ProfileService profileService;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private PropertiesConfig configuration;

    private UserMigrationBulkConsumer consumer;
    private final List<String> writtenFiles = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        consumer = new UserMigrationBulkConsumer();

        setField("userMigrationService", userMigrationService);
        setField("cassandraOperation", cassandraOperation);
        setField("objectMapper", new ObjectMapper());
        setField("outboundRequestHandlerService", outboundRequestHandlerService);
        setField("serverProperties", serverProperties);
        setField("storageService", storageService);
        setField("profileService", profileService);
        setField("accessTokenValidator", accessTokenValidator);
        consumer.configuration = configuration;

        when(serverProperties.getOrgHierarchyBulkUploadContainerName()).thenReturn("bulk-container");
        when(serverProperties.getCloudContainerName()).thenReturn("cloud-container");
        when(serverProperties.getSbApiKey()).thenReturn("apikey");
        when(configuration.getLmsServiceHost()).thenReturn("http://lms");
        when(configuration.getLmsUserSearchEndPoint()).thenReturn("/search");
    }

    @AfterEach
    void tearDown() {
        for (String f : writtenFiles) {
            new File(Constants.LOCAL_BASE_PATH + f).delete();
        }
    }

    private void setField(String name, Object value) throws Exception {
        Field f = UserMigrationBulkConsumer.class.getDeclaredField(name);
        f.setAccessible(true);
        f.set(consumer, value);
    }

    private Object invokePrivate(String name, Class<?>[] paramTypes, Object... args) throws Exception {
        Method m = UserMigrationBulkConsumer.class.getDeclaredMethod(name, paramTypes);
        m.setAccessible(true);
        return m.invoke(consumer, args);
    }

    // ---------- workbook helpers ----------

    private byte[] buildWorkbook(List<String[]> rows) throws Exception {
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            XSSFSheet sheet = wb.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Email");
            header.createCell(1).setCellValue("CurrentOrg");
            header.createCell(2).setCellValue("TargetOrg");
            header.createCell(3).setCellValue("NotifyUser");
            int rowIdx = 1;
            for (String[] r : rows) {
                Row row = sheet.createRow(rowIdx++);
                for (int c = 0; c < r.length; c++) {
                    if (r[c] != null) {
                        row.createCell(c).setCellValue(r[c]);
                    }
                }
            }
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            wb.write(bos);
            return bos.toByteArray();
        }
    }

    private String stubDownload(byte[] bytes) {
        String fileName = "test-" + UUID.randomUUID() + ".xlsx";
        writtenFiles.add(fileName);
        doAnswer(invocation -> {
            if (bytes != null) {
                Files.write(Paths.get(Constants.LOCAL_BASE_PATH + fileName), bytes);
            }
            return new SBApiResponse();
        }).when(storageService).downloadFile(eq(fileName), anyString());
        return fileName;
    }

    private AtomicReference<byte[]> stubUploadCapture(boolean success) {
        AtomicReference<byte[]> captured = new AtomicReference<>();
        doAnswer(invocation -> {
            File f = invocation.getArgument(0);
            captured.set(Files.readAllBytes(f.toPath()));
            SBApiResponse resp = new SBApiResponse();
            resp.setResponseCode(success ? HttpStatus.OK : HttpStatus.INTERNAL_SERVER_ERROR);
            return resp;
        }).when(storageService).uploadFile(any(File.class), anyString(), anyString());
        return captured;
    }

    private String message(String identifier, String rootOrgId, String fileName, String token, String frameworkId) {
        return String.format(
                "{\"identifier\":\"%s\",\"rootOrgId\":\"%s\",\"fileName\":\"%s\",\"x-authenticated-user-token\":\"%s\",\"frameworkId\":\"%s\"}",
                identifier, rootOrgId, fileName, token, frameworkId);
    }

    /**
     * Builds a frameworkData map producing: orgIdToChannelMap = {currentOrgId: currentChannel, targetOrgId: targetChannel}
     * and orgHierarchyMap = {currentOrgId: {targetOrgId}} (targetOrgId is a direct/forward descendant of currentOrgId).
     */
    private Map<String, Object> frameworkData(String currentOrgId, String currentChannel, String targetOrgId, String targetChannel) {
        Map<String, Object> targetTerm = new HashMap<>();
        targetTerm.put("name", targetChannel);
        Map<String, Object> targetAdditionalProps = new HashMap<>();
        targetAdditionalProps.put("orgId", targetOrgId);
        targetTerm.put("additionalProperties", targetAdditionalProps);

        Map<String, Object> currentTerm = new HashMap<>();
        currentTerm.put("name", currentChannel);
        Map<String, Object> currentAdditionalProps = new HashMap<>();
        currentAdditionalProps.put("orgId", currentOrgId);
        currentTerm.put("additionalProperties", currentAdditionalProps);
        currentTerm.put("associations", Collections.singletonList(targetTerm));

        Map<String, Object> category = new HashMap<>();
        category.put("terms", Arrays.asList(currentTerm, targetTerm));

        Map<String, Object> framework = new HashMap<>();
        framework.put("categories", Collections.singletonList(category));

        Map<String, Object> result = new HashMap<>();
        result.put("framework", framework);

        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("result", result);
        return frameworkData;
    }

    private void stubRoles(String... roles) throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put("user_roles", Arrays.asList(roles));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenReturn(payload);
    }

    private void stubUserSearch(String expectedOrgId, String userId, boolean found) {
        Map<String, Object> response;
        if (found) {
            Map<String, Object> user = new HashMap<>();
            user.put(Constants.USER_ID, userId);
            user.put(Constants.ROOT_ORG_ID, expectedOrgId);
            Map<String, Object> responseObj = new HashMap<>();
            responseObj.put(Constants.CONTENT, Collections.singletonList(user));
            Map<String, Object> result = new HashMap<>();
            result.put(Constants.RESPONSE, responseObj);
            response = new HashMap<>();
            response.put(Constants.RESPONSE_CODE, Constants.OK);
            response.put(Constants.RESULT, result);
        } else {
            response = new HashMap<>();
            response.put(Constants.RESPONSE_CODE, Constants.OK);
            Map<String, Object> result = new HashMap<>();
            Map<String, Object> responseObj = new HashMap<>();
            responseObj.put(Constants.CONTENT, Collections.emptyList());
            result.put(Constants.RESPONSE, responseObj);
            response.put(Constants.RESULT, result);
        }
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), any(), isNull())).thenReturn(response);
    }

    private String getCellString(byte[] uploadedBytes, int rowIndex, int colIndex) throws Exception {
        try (XSSFWorkbook wb = new XSSFWorkbook(new ByteArrayInputStream(uploadedBytes))) {
            Row row = wb.getSheetAt(0).getRow(rowIndex);
            Cell cell = row.getCell(colIndex);
            return cell == null ? null : cell.getStringCellValue();
        }
    }

    // ================= initiateBulkUserTransferProcess (V1) =================

    @Test
    void initiateBulkUserTransferProcess_missingFileUpdatesFailedStatusWithEmptyFileMessage() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        String fileName = stubDownload(null); // no bytes written -> file does not exist

        consumer.initiateBulkUserTransferProcess(message("REG-1", "org1", fileName, "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(Constants.FAILED_UPPERCASE, finalUpdate.get(Constants.STATUS));
        assertEquals(Constants.EMPTY_FILE, finalUpdate.get(Constants.COMMENT));
    }

    @Test
    void initiateBulkUserTransferProcess_headerRowMissingUpdatesFailedStatus() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        byte[] bytes;
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            wb.createSheet("Sheet1"); // no rows at all -> getRow(0) is null
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            wb.write(bos);
            bytes = bos.toByteArray();
        }
        String fileName = stubDownload(bytes);

        consumer.initiateBulkUserTransferProcess(message("REG-2", "org1", fileName, "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(Constants.FAILED_UPPERCASE, finalUpdate.get(Constants.STATUS));
        assertEquals(Constants.HEADER_ROW_NOT_FOUND, finalUpdate.get(Constants.COMMENT));
    }

    @Test
    void initiateBulkUserTransferProcess_successfulTransferForMdoAdmin() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);
        stubUserSearch("org1", "u1", true);

        SBApiResponse migrateResp = new SBApiResponse();
        migrateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenReturn(migrateResp);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-3", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.SUCCESS_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        verify(profileService).migrateUser(anyMap(), eq("token"), eq("apikey"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(Constants.COMPLETED, finalUpdate.get(Constants.STATUS));
        assertEquals(1, finalUpdate.get(Constants.SUCCESSFUL_RECORDS_COUNT));
    }

    @Test
    void initiateBulkUserTransferProcess_missingRequiredFieldsMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-4", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.MISSING_REQUIRED_FIELDS, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_organizationMismatchMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        // rootOrgId ("orgOTHER") does not match the row's current org id ("org1")
        consumer.initiateBulkUserTransferProcess(message("REG-5", "orgOTHER", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.ORGANIZATION_MISMATCH, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_currentOrgNotFoundMarksRowFailed() throws Exception {
        // frameworkData has no terms at all -> orgIdToChannelMap is empty
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        stubRoles(Constants.MDO_ADMIN);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-6", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.CURRENT_ORG_NOT_FOUND, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_targetOrgNotFoundMarksRowFailed() throws Exception {
        // Build a framework where only the current org (with no children) is present
        Map<String, Object> currentTerm = new HashMap<>();
        currentTerm.put("name", "Current Org");
        Map<String, Object> additionalProps = new HashMap<>();
        additionalProps.put("orgId", "org1");
        currentTerm.put("additionalProperties", additionalProps);
        Map<String, Object> category = new HashMap<>();
        category.put("terms", Collections.singletonList(currentTerm));
        Map<String, Object> framework = new HashMap<>();
        framework.put("categories", Collections.singletonList(category));
        Map<String, Object> result = new HashMap<>();
        result.put("framework", framework);
        Map<String, Object> fwData = new HashMap<>();
        fwData.put("result", result);

        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(fwData);
        stubRoles(Constants.MDO_ADMIN);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-7", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.TARGET_ORG_NOT_FOUND, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_roleNotAllowedMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles("SOME_OTHER_ROLE");

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-8", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.TRANSFER_NOT_ALLOWED, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_tokenExtractionExceptionYieldsNoRolesAndFailsRow() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        when(accessTokenValidator.extractTokenPayload(anyString())).thenThrow(new RuntimeException("bad token"));

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-9", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.TRANSFER_NOT_ALLOWED, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_userNotFoundInCurrentOrgMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);
        stubUserSearch("org1", "u1", false);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-10", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.USER_NOT_FOUND_IN_CURRENT_ORG, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_targetOrgNameMismatchMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);
        stubUserSearch("org1", "u1", true);

        // Excel's displayed target name ("Wrong Display Name") does not match the channel map's
        // value for org2 ("Target Org")
        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Wrong Display Name <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-11", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertTrue(getCellString(uploaded.get(), 1, 5).contains("Target organization name mismatch"));
    }

    @Test
    void initiateBulkUserTransferProcess_userTransferApiFailureMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);
        stubUserSearch("org1", "u1", true);

        SBApiResponse migrateResp = new SBApiResponse();
        migrateResp.put(Constants.RESPONSE, "failed");
        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenReturn(migrateResp);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-12", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.USER_TRANSFER_FAILED, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_emptyRowsAreSkippedFromTotalCount() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);
        stubUserSearch("org1", "u1", true);
        SBApiResponse migrateResp = new SBApiResponse();
        migrateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenReturn(migrateResp);

        List<String[]> rows = new ArrayList<>();
        rows.add(new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"});
        rows.add(new String[]{null, null, null, null}); // fully blank row, should be skipped
        byte[] wbBytes = buildWorkbook(rows);
        String fileName = stubDownload(wbBytes);
        stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-13", "org1", fileName, "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(1, finalUpdate.get(Constants.TOTAL_RECORDS));
    }

    @Test
    void initiateBulkUserTransferProcess_exceptionDuringProcessingUpdatesFailedStatus() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenThrow(new RuntimeException("fw service down"));

        consumer.initiateBulkUserTransferProcess(message("REG-14", "org1", "whatever.xlsx", "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
    }

    // ================= initiateBulkUserTransferProcessV2 =================

    @Test
    void initiateBulkUserTransferProcessV2_successViaNoRestrictionRole() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SUPER_ADMIN");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn("");
        stubRoles("SUPER_ADMIN");
        stubUserSearch("org1", "u1", true);

        SBApiResponse migrateResp = new SBApiResponse();
        migrateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenReturn(migrateResp);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-20", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.SUCCESS_UPPERCASE, getCellString(uploaded.get(), 1, 4));
    }

    @Test
    void initiateBulkUserTransferProcessV2_successViaRestrictionRoleUsingFrameworkCheck() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("RESTRICTED_ADMIN");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn("");
        stubRoles("RESTRICTED_ADMIN");
        stubUserSearch("org1", "u1", true);

        SBApiResponse migrateResp = new SBApiResponse();
        migrateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenReturn(migrateResp);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-21", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.SUCCESS_UPPERCASE, getCellString(uploaded.get(), 1, 4));
    }

    @Test
    void initiateBulkUserTransferProcessV2_successViaForwardPathRole() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn(Constants.MDO_ADMIN);
        stubRoles(Constants.MDO_ADMIN);
        stubUserSearch("org1", "u1", true);

        SBApiResponse migrateResp = new SBApiResponse();
        migrateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenReturn(migrateResp);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-22", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.SUCCESS_UPPERCASE, getCellString(uploaded.get(), 1, 4));
    }

    @Test
    void initiateBulkUserTransferProcessV2_targetChannelResolvedViaCassandraFallback() throws Exception {
        // target org is NOT present in the framework-derived channel map at all
        Map<String, Object> currentTerm = new HashMap<>();
        currentTerm.put("name", "Current Org");
        Map<String, Object> additionalProps = new HashMap<>();
        additionalProps.put("orgId", "org1");
        currentTerm.put("additionalProperties", additionalProps);
        Map<String, Object> category = new HashMap<>();
        category.put("terms", Collections.singletonList(currentTerm));
        Map<String, Object> framework = new HashMap<>();
        framework.put("categories", Collections.singletonList(category));
        Map<String, Object> result = new HashMap<>();
        result.put("framework", framework);
        Map<String, Object> fwData = new HashMap<>();
        fwData.put("result", result);
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(fwData);

        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SUPER_ADMIN");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn("");
        stubRoles("SUPER_ADMIN");
        stubUserSearch("org1", "u1", true);

        Map<String, Object> cassandraOrgRecord = new HashMap<>();
        cassandraOrgRecord.put(Constants.CHANNEL, "Target Org");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(Collections.singletonList(cassandraOrgRecord));

        SBApiResponse migrateResp = new SBApiResponse();
        migrateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenReturn(migrateResp);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-23", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.SUCCESS_UPPERCASE, getCellString(uploaded.get(), 1, 4));
    }

    @Test
    void initiateBulkUserTransferProcessV2_noMatchingRoleMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SUPER_ADMIN");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("RESTRICTED_ADMIN");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn(Constants.MDO_ADMIN);
        stubRoles("UNRELATED_ROLE");

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-24", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.TRANSFER_NOT_ALLOWED, getCellString(uploaded.get(), 1, 5));
    }

    // ================= shutdown handling =================

    @Test
    void shutdownHook_processesBufferedMessagesAndClearsBuffer() throws Exception {
        Field bufferField = UserMigrationBulkConsumer.class.getDeclaredField("messageBuffer");
        bufferField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<String> buffer = (List<String>) bufferField.get(consumer);
        buffer.add("{\"identifier\":\"REG-30\",\"rootOrgId\":\"org1\"}");

        consumer.shutdownHook();

        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
        assertTrue(buffer.isEmpty());
    }

    @Test
    void updateDBStatusAtShutDown_malformedJsonIsSwallowed() {
        consumer.updateDBStatusAtShutDown("not-json");

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void updateDBStatusAtShutDown_validJsonUpdatesStatus() throws Exception {
        consumer.updateDBStatusAtShutDown("{\"identifier\":\"REG-31\",\"rootOrgId\":\"org1\"}");

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
        assertEquals(Constants.PROCESS_INTERRUPTED_DURING_SHUTDOWN, captor.getValue().get(Constants.COMMENT));
    }

    // ================= Kafka listener entry points (synchronous branch only) =================

    @Test
    void processBulkUserTransferMessage_blankValueLogsErrorWithoutDispatching() throws Exception {
        consumer.processBulkUserTransferMessage(new ConsumerRecord<>("topic", 0, 0L, "key", ""));

        Field bufferField = UserMigrationBulkConsumer.class.getDeclaredField("messageBuffer");
        bufferField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<String> buffer = (List<String>) bufferField.get(consumer);
        assertTrue(buffer.isEmpty());
    }

    @Test
    void processBulkUserTransferMessageV2_blankValueLogsErrorWithoutDispatching() throws Exception {
        consumer.processBulkUserTransferMessageV2(new ConsumerRecord<>("topic", 0, 0L, "key", ""));

        Field bufferField = UserMigrationBulkConsumer.class.getDeclaredField("messageBuffer");
        bufferField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<String> buffer = (List<String>) bufferField.get(consumer);
        assertTrue(buffer.isEmpty());
    }

    // ================= small private-helper edge cases (direct reflection) =================

    @Test
    void extractOrgIdFromName_noBracketsReturnsInputUnchanged() throws Exception {
        Object out = invokePrivate("extractOrgIdFromName", new Class[]{String.class}, "PlainOrgName");
        assertEquals("PlainOrgName", out);
    }

    @Test
    void extractOrgNameFromInput_noBracketsReturnsTrimmedInput() throws Exception {
        Object out = invokePrivate("extractOrgNameFromInput", new Class[]{String.class}, "  PlainOrgName  ");
        assertEquals("PlainOrgName", out);
    }

    @Test
    void getCellStringValue_handlesNumericBooleanAndNullCells() throws Exception {
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            XSSFSheet sheet = wb.createSheet();
            Row row = sheet.createRow(0);
            Cell numericCell = row.createCell(0);
            numericCell.setCellValue(42);
            Cell booleanCell = row.createCell(1);
            booleanCell.setCellValue(true);

            Object numericResult = invokePrivate("getCellStringValue", new Class[]{Cell.class}, numericCell);
            Object booleanResult = invokePrivate("getCellStringValue", new Class[]{Cell.class}, booleanCell);
            Object nullResult = invokePrivate("getCellStringValue", new Class[]{Cell.class}, new Object[]{null});

            assertEquals("42", numericResult);
            assertEquals("true", booleanResult);
            assertEquals("", nullResult);
        }
    }

    @Test
    void findOrAddColumn_reusesExistingNamedColumn() throws Exception {
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            XSSFSheet sheet = wb.createSheet();
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Email");
            header.createCell(1).setCellValue(Constants.PASCALCASESTATUS);

            Object index = invokePrivate("findOrAddColumn", new Class[]{Row.class, String.class}, header, Constants.PASCALCASESTATUS);

            assertEquals(1, index);
        }
    }

    @Test
    void isEmptyRow_trueForBlankRowFalseForDataRow() throws Exception {
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            XSSFSheet sheet = wb.createSheet();
            Row blankRow = sheet.createRow(0);
            Row dataRow = sheet.createRow(1);
            dataRow.createCell(0).setCellValue("value");

            Object blankResult = invokePrivate("isEmptyRow", new Class[]{Row.class}, blankRow);
            Object dataResult = invokePrivate("isEmptyRow", new Class[]{Row.class}, dataRow);

            assertEquals(true, blankResult);
            assertEquals(false, dataResult);
        }
    }
}
