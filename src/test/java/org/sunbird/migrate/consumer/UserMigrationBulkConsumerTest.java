package org.sunbird.migrate.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.CellType;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFSheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.slf4j.Logger;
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
import java.io.FileInputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.timeout;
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

    /**
     * Windows blocks deleting a file that still has an open handle; POSIX (Linux/Mac) does not,
     * so forcing a delete failure there instead requires removing write permission on the file's
     * own parent directory. Tests that simulate a deletion failure branch on this.
     */
    private static final boolean IS_WINDOWS = System.getProperty("os.name", "").toLowerCase().contains("win");

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        consumer = new UserMigrationBulkConsumer(userMigrationService, cassandraOperation, new ObjectMapper(),
                outboundRequestHandlerService, serverProperties, storageService, profileService,
                accessTokenValidator, configuration);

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

    private void stubRoles(String... roles) {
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
    void updateDBStatusAtShutDown_validJsonUpdatesStatus() {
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

    // ================= additional coverage: async dispatch, uncovered branches =================

    @Test
    void processBulkUserTransferMessage_nonBlankValueDispatchesAsyncProcessing() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        String fileName = stubDownload(null);
        String msg = message("REG-40", "org1", fileName, "token", "fw1");

        consumer.processBulkUserTransferMessage(new ConsumerRecord<>("topic", 0, 0L, "key", msg));

        verify(cassandraOperation, timeout(5000).times(2)).updateRecord(anyString(), anyString(), anyMap(), anyMap());

        Field bufferField = UserMigrationBulkConsumer.class.getDeclaredField("messageBuffer");
        bufferField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<String> buffer = (List<String>) bufferField.get(consumer);
        int attempts = 0;
        while (!buffer.isEmpty() && attempts++ < 50) {
            Thread.sleep(50);
        }
        assertTrue(buffer.isEmpty());
    }

    @Test
    void processBulkUserTransferMessageV2_nonBlankValueDispatchesAsyncProcessing() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        String fileName = stubDownload(null);
        String msg = message("REG-41", "org1", fileName, "token", "fw1");

        consumer.processBulkUserTransferMessageV2(new ConsumerRecord<>("topic", 0, 0L, "key", msg));

        verify(cassandraOperation, timeout(5000).times(2)).updateRecord(anyString(), anyString(), anyMap(), anyMap());

        Field bufferField = UserMigrationBulkConsumer.class.getDeclaredField("messageBuffer");
        bufferField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<String> buffer = (List<String>) bufferField.get(consumer);
        int attempts = 0;
        while (!buffer.isEmpty() && attempts++ < 50) {
            Thread.sleep(50);
        }
        assertTrue(buffer.isEmpty());
    }

    @Test
    void initiateBulkUserTransferProcess_malformedJsonDoesNotUpdateStatus() {
        consumer.initiateBulkUserTransferProcess("not-json");

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void initiateBulkUserTransferProcessV2_malformedJsonDoesNotUpdateStatus() {
        consumer.initiateBulkUserTransferProcessV2("not-json");

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void initiateBulkUserTransferProcess_uploadFailureStillCompletesWhenNoFailedRows() throws Exception {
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
        stubUploadCapture(false);

        consumer.initiateBulkUserTransferProcess(message("REG-42", "org1", fileName, "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(Constants.COMPLETED, finalUpdate.get(Constants.STATUS));
    }

    @Test
    void initiateBulkUserTransferProcess_userTransferThrowsExceptionMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);
        stubUserSearch("org1", "u1", true);

        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenThrow(new RuntimeException("migrate api down"));

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-43", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.USER_TRANSFER_FAILED, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_userFoundButRootOrgMismatchMarksUserNotFound() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);
        // user is found by the search API but belongs to a different root org than the one queried
        stubUserSearch("orgSomethingElse", "u1", true);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-44", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.USER_NOT_FOUND_IN_CURRENT_ORG, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_searchApiReturnsNullMarksUserNotFound() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), any(), isNull())).thenReturn(null);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-45", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.USER_NOT_FOUND_IN_CURRENT_ORG, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_searchApiThrowsExceptionMarksUserNotFound() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), any(), isNull()))
                .thenThrow(new RuntimeException("search api down"));

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-46", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.USER_NOT_FOUND_IN_CURRENT_ORG, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcessV2_noRestrictionRoleCassandraLookupThrowsMarksTransferNotAllowed() throws Exception {
        // target org is absent from the framework-derived maps entirely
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
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenThrow(new RuntimeException("cassandra down"));

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-47", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.TRANSFER_NOT_ALLOWED, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcessV2_forwardPathRoleTargetChannelUnresolvableMarksTargetOrgNotFound() throws Exception {
        // target org is a hierarchy descendant (forward path check passes) but has no channel/name
        // in the framework and no cassandra fallback record either
        Map<String, Object> targetTerm = new HashMap<>();
        Map<String, Object> targetProps = new HashMap<>();
        targetProps.put("orgId", "org2");
        targetTerm.put("additionalProperties", targetProps);

        Map<String, Object> currentTerm = new HashMap<>();
        currentTerm.put("name", "Current Org");
        Map<String, Object> currentProps = new HashMap<>();
        currentProps.put("orgId", "org1");
        currentTerm.put("additionalProperties", currentProps);
        currentTerm.put("associations", Collections.singletonList(targetTerm));

        Map<String, Object> category = new HashMap<>();
        category.put("terms", Arrays.asList(currentTerm, targetTerm));
        Map<String, Object> framework = new HashMap<>();
        framework.put("categories", Collections.singletonList(category));
        Map<String, Object> result = new HashMap<>();
        result.put("framework", framework);
        Map<String, Object> fwData = new HashMap<>();
        fwData.put("result", result);
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(fwData);

        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn(Constants.MDO_ADMIN);
        stubRoles(Constants.MDO_ADMIN);
        stubUserSearch("org1", "u1", true);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(Collections.emptyList());

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-48", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.TARGET_ORG_NOT_FOUND, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcessV2_userTransferThrowsExceptionMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SUPER_ADMIN");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn("");
        stubRoles("SUPER_ADMIN");
        stubUserSearch("org1", "u1", true);

        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenThrow(new RuntimeException("migrate api down"));

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-49", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.USER_TRANSFER_FAILED, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void parseConfiguredRoles_filtersBlankEntriesAndTrimsValues() throws Exception {
        Object rolesObj = invokePrivate("parseConfiguredRoles", new Class[]{String.class}, " ROLE_A , , ROLE_B ,");
        @SuppressWarnings("unchecked")
        List<String> roles = (List<String>) rolesObj;
        assertEquals(Arrays.asList("ROLE_A", "ROLE_B"), roles);

        Object emptyRolesObj = invokePrivate("parseConfiguredRoles", new Class[]{String.class}, "");
        assertTrue(((List<String>) emptyRolesObj).isEmpty());
    }

    @Test
    void isInSameHierarchyPathAndIsAncestor_reflectionCoverage() throws Exception {
        Map<String, Set<String>> hierarchyMap = new HashMap<>();
        hierarchyMap.put("org1", new HashSet<>(Arrays.asList("org2", "org3")));
        hierarchyMap.put("org2", Collections.emptySet());

        Object sameHierarchyTrue = invokePrivate("isInSameHierarchyPath",
                new Class[]{String.class, String.class, Map.class}, "org1", "org2", hierarchyMap);
        assertEquals(true, sameHierarchyTrue);

        Object sameHierarchyFalse = invokePrivate("isInSameHierarchyPath",
                new Class[]{String.class, String.class, Map.class}, "org1", "org4", hierarchyMap);
        assertEquals(false, sameHierarchyFalse);

        Map<String, Set<String>> ancestorMap = new HashMap<>();
        ancestorMap.put("orgX", new HashSet<>(Collections.singletonList("orgY")));
        Object ancestorTrue = invokePrivate("isAncestor",
                new Class[]{String.class, String.class, Map.class}, "orgX", "orgY", ancestorMap);
        assertEquals(true, ancestorTrue);
    }

    // ================= additional coverage: private helper edge cases =================

    @Test
    void getOrgDetails_cachesResultAndSkipsSecondCassandraLookup() throws Exception {
        Map<String, Map<String, Object>> orgCache = new HashMap<>();
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put(Constants.CHANNEL, "Cached Channel");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(Collections.singletonList(orgRecord));

        Object first = invokePrivate("getOrgDetails", new Class[]{String.class, Map.class}, "org1", orgCache);
        Object second = invokePrivate("getOrgDetails", new Class[]{String.class, Map.class}, "org1", orgCache);

        assertEquals(orgRecord, first);
        assertEquals(orgRecord, second);
        verify(cassandraOperation, times(1)).getRecordsByProperties(anyString(), anyString(), anyMap(), isNull());
    }

    @Test
    void getOrgDetails_emptyCassandraResultReturnsEmptyMapWithoutCaching() throws Exception {
        Map<String, Map<String, Object>> orgCache = new HashMap<>();
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(Collections.emptyList());

        Object result = invokePrivate("getOrgDetails", new Class[]{String.class, Map.class}, "orgMissing", orgCache);

        assertTrue(((Map<?, ?>) result).isEmpty());
        assertTrue(orgCache.isEmpty());
    }

    @Test
    void isValidOrgInFramework_trueWhenOrgIsChildOfAnotherEntry() throws Exception {
        Map<String, Set<String>> hierarchyMap = new HashMap<>();
        hierarchyMap.put("org1", new HashSet<>(Collections.singletonList("org2")));

        Object foundAsChild = invokePrivate("isValidOrgInFramework", new Class[]{String.class, Map.class}, "org2", hierarchyMap);
        Object notFound = invokePrivate("isValidOrgInFramework", new Class[]{String.class, Map.class}, "org9", hierarchyMap);

        assertEquals(true, foundAsChild);
        assertEquals(false, notFound);
    }

    @Test
    void findForwardPath_cycleInHierarchyDoesNotLoopForever() throws Exception {
        Map<String, Set<String>> hierarchyMap = new HashMap<>();
        hierarchyMap.put("org1", new HashSet<>(Collections.singletonList("org2")));
        hierarchyMap.put("org2", new HashSet<>(Collections.singletonList("org1")));
        Set<String> visited = new HashSet<>();

        Object found = invokePrivate("findForwardPath",
                new Class[]{String.class, String.class, Map.class, Set.class}, "org1", "orgMissing", hierarchyMap, visited);

        assertEquals(false, found);
    }

    @Test
    void getUserByEmailAndOrg_nonOkResponseCodeReturnsNull() throws Exception {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESPONSE_CODE, "SERVER_ERROR");
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), any(), isNull())).thenReturn(response);

        Object result = invokePrivate("getUserByEmailAndOrg", new Class[]{String.class, String.class}, "user@example.com", "org1");

        assertNull(result);
    }

    @Test
    void getUserByEmailAndOrg_okResponseWithoutResultReturnsNull() throws Exception {
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESPONSE_CODE, Constants.OK); // no RESULT key at all
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), any(), isNull())).thenReturn(response);

        Object result = invokePrivate("getUserByEmailAndOrg", new Class[]{String.class, String.class}, "user@example.com", "org1");

        assertNull(result);
    }

    @Test
    void getUserByEmailAndOrg_resultWithoutResponseReturnsNull() throws Exception {
        Map<String, Object> result = new HashMap<>(); // no RESPONSE key
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESPONSE_CODE, Constants.OK);
        response.put(Constants.RESULT, result);
        when(outboundRequestHandlerService.fetchResultUsingPost(eq("http://lms/search"), any(), isNull())).thenReturn(response);

        Object out = invokePrivate("getUserByEmailAndOrg", new Class[]{String.class, String.class}, "user@example.com", "org1");

        assertNull(out);
    }

    // ================= additional coverage: static instance accessor =================

    @Test
    void init_setsStaticInstanceAccessibleViaGetInstance() {
        consumer.init();

        assertEquals(consumer, UserMigrationBulkConsumer.getInstance());
    }

    // ================= additional coverage: Kafka listener outer catch blocks =================

    @Test
    void processBulkUserTransferMessage_exceptionInTryBlockIsCaughtAndLogged() throws Exception {
        @SuppressWarnings("unchecked")
        ConsumerRecord<String, String> data = mock(ConsumerRecord.class);
        when(data.value()).thenReturn("msg").thenThrow(new RuntimeException("boom"));

        consumer.processBulkUserTransferMessage(data);

        Field bufferField = UserMigrationBulkConsumer.class.getDeclaredField("messageBuffer");
        bufferField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<String> buffer = (List<String>) bufferField.get(consumer);
        assertTrue(buffer.isEmpty());
    }

    @Test
    void processBulkUserTransferMessageV2_exceptionInTryBlockIsCaughtAndLogged() throws Exception {
        @SuppressWarnings("unchecked")
        ConsumerRecord<String, String> data = mock(ConsumerRecord.class);
        when(data.value()).thenReturn("msg").thenThrow(new RuntimeException("boom"));

        consumer.processBulkUserTransferMessageV2(data);

        Field bufferField = UserMigrationBulkConsumer.class.getDeclaredField("messageBuffer");
        bufferField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<String> buffer = (List<String>) bufferField.get(consumer);
        assertTrue(buffer.isEmpty());
    }

    // ================= additional coverage: zero-byte / corrupt file / locked-file branches (V1) =================

    @Test
    void initiateBulkUserTransferProcess_zeroByteFileUpdatesFailedStatusWithEmptyFileMessage() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        String fileName = stubDownload(new byte[0]); // file exists but has zero length

        consumer.initiateBulkUserTransferProcess(message("REG-51", "org1", fileName, "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(Constants.FAILED_UPPERCASE, finalUpdate.get(Constants.STATUS));
        assertEquals(Constants.EMPTY_FILE, finalUpdate.get(Constants.COMMENT));
    }

    @Test
    void initiateBulkUserTransferProcess_corruptWorkbookFileLeavesWorkbookNullInFinally() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        byte[] corruptBytes = {1, 2, 3, 4, 5};
        String fileName = stubDownload(corruptBytes);

        consumer.initiateBulkUserTransferProcess(message("REG-52", "org1", fileName, "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(Constants.FAILED_UPPERCASE, finalUpdate.get(Constants.STATUS));
    }

    @Test
    void initiateBulkUserTransferProcess_fileDeletionFailureLogsWarningButCompletesSuccessfully() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);
        stubUserSearch("org1", "u1", true);

        SBApiResponse migrateResp = new SBApiResponse();
        migrateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenReturn(migrateResp);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));

        String fileName = "lockdir-" + UUID.randomUUID() + "/test-" + UUID.randomUUID() + ".xlsx";
        writtenFiles.add(fileName);
        File localFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        AtomicReference<FileInputStream> lockHolder = new AtomicReference<>();
        doAnswer(invocation -> {
            localFile.getParentFile().mkdirs();
            Files.write(localFile.toPath(), wbBytes);
            if (IS_WINDOWS) {
                lockHolder.set(new FileInputStream(localFile));
            } else {
                localFile.getParentFile().setWritable(false);
            }
            return new SBApiResponse();
        }).when(storageService).downloadFile(eq(fileName), anyString());
        stubUploadCapture(true);

        try {
            consumer.initiateBulkUserTransferProcess(message("REG-50", "org1", fileName, "token", "fw1"));

            assertTrue(localFile.exists());
        } finally {
            if (!IS_WINDOWS) {
                localFile.getParentFile().setWritable(true);
            }
            FileInputStream lock = lockHolder.get();
            if (lock != null) {
                lock.close();
            }
        }
    }

    @Test
    void initiateBulkUserTransferProcess_migrateResponseNullMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_ADMIN);
        stubUserSearch("org1", "u1", true);
        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenReturn(null);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-54", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.USER_TRANSFER_FAILED, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcess_mdoLeaderRoleUsesFrameworkValidation() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        stubRoles(Constants.MDO_LEADER);
        stubUserSearch("org1", "u1", true);

        SBApiResponse migrateResp = new SBApiResponse();
        migrateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenReturn(migrateResp);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "true"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcess(message("REG-53", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.SUCCESS_UPPERCASE, getCellString(uploaded.get(), 1, 4));
    }

    // ================= additional coverage: V2 missing branches mirroring V1 =================

    @Test
    void initiateBulkUserTransferProcessV2_exceptionDuringProcessingUpdatesFailedStatus() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenThrow(new RuntimeException("fw service down"));

        consumer.initiateBulkUserTransferProcessV2(message("REG-61", "org1", "whatever.xlsx", "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
    }

    @Test
    void initiateBulkUserTransferProcessV2_missingFileUpdatesFailedStatusWithEmptyFileMessage() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        String fileName = stubDownload(null); // no bytes written -> file does not exist

        consumer.initiateBulkUserTransferProcessV2(message("REG-62", "org1", fileName, "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(Constants.FAILED_UPPERCASE, finalUpdate.get(Constants.STATUS));
        assertEquals(Constants.EMPTY_FILE, finalUpdate.get(Constants.COMMENT));
    }

    @Test
    void initiateBulkUserTransferProcessV2_zeroByteFileUpdatesFailedStatusWithEmptyFileMessage() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        String fileName = stubDownload(new byte[0]);

        consumer.initiateBulkUserTransferProcessV2(message("REG-63", "org1", fileName, "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(Constants.FAILED_UPPERCASE, finalUpdate.get(Constants.STATUS));
        assertEquals(Constants.EMPTY_FILE, finalUpdate.get(Constants.COMMENT));
    }

    @Test
    void initiateBulkUserTransferProcessV2_headerRowMissingUpdatesFailedStatus() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        byte[] bytes;
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            wb.createSheet("Sheet1"); // no rows at all -> getRow(0) is null
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            wb.write(bos);
            bytes = bos.toByteArray();
        }
        String fileName = stubDownload(bytes);

        consumer.initiateBulkUserTransferProcessV2(message("REG-64", "org1", fileName, "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(Constants.FAILED_UPPERCASE, finalUpdate.get(Constants.STATUS));
        assertEquals(Constants.HEADER_ROW_NOT_FOUND, finalUpdate.get(Constants.COMMENT));
    }

    @Test
    void initiateBulkUserTransferProcessV2_emptyRowsAreSkippedFromTotalCount() throws Exception {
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

        List<String[]> rows = new ArrayList<>();
        rows.add(new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"});
        rows.add(new String[]{null, null, null, null});
        byte[] wbBytes = buildWorkbook(rows);
        String fileName = stubDownload(wbBytes);
        stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-65", "org1", fileName, "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(1, finalUpdate.get(Constants.TOTAL_RECORDS));
    }

    @Test
    void initiateBulkUserTransferProcessV2_corruptWorkbookFileLeavesWorkbookNullInFinally() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        byte[] corruptBytes = {1, 2, 3, 4, 5};
        String fileName = stubDownload(corruptBytes);

        consumer.initiateBulkUserTransferProcessV2(message("REG-66", "org1", fileName, "token", "fw1"));

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation, times(2)).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> finalUpdate = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertEquals(Constants.FAILED_UPPERCASE, finalUpdate.get(Constants.STATUS));
    }

    @Test
    void initiateBulkUserTransferProcessV2_fileDeletionFailureLogsWarningButCompletesSuccessfully() throws Exception {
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

        String fileName = "lockdir-" + UUID.randomUUID() + "/test-" + UUID.randomUUID() + ".xlsx";
        writtenFiles.add(fileName);
        File localFile = new File(Constants.LOCAL_BASE_PATH + fileName);
        AtomicReference<FileInputStream> lockHolder = new AtomicReference<>();
        doAnswer(invocation -> {
            localFile.getParentFile().mkdirs();
            Files.write(localFile.toPath(), wbBytes);
            if (IS_WINDOWS) {
                lockHolder.set(new FileInputStream(localFile));
            } else {
                localFile.getParentFile().setWritable(false);
            }
            return new SBApiResponse();
        }).when(storageService).downloadFile(eq(fileName), anyString());
        stubUploadCapture(true);

        try {
            consumer.initiateBulkUserTransferProcessV2(message("REG-67", "org1", fileName, "token", "fw1"));

            assertTrue(localFile.exists());
        } finally {
            if (!IS_WINDOWS) {
                localFile.getParentFile().setWritable(true);
            }
            FileInputStream lock = lockHolder.get();
            if (lock != null) {
                lock.close();
            }
        }
    }

    @Test
    void initiateBulkUserTransferProcessV2_missingRequiredFieldsMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SUPER_ADMIN");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn("");
        stubRoles("SUPER_ADMIN");

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-68", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.MISSING_REQUIRED_FIELDS, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcessV2_organizationMismatchMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SUPER_ADMIN");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn("");
        stubRoles("SUPER_ADMIN");

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-69", "orgOTHER", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.ORGANIZATION_MISMATCH, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcessV2_currentOrgNotFoundMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString())).thenReturn(Collections.emptyMap());
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SUPER_ADMIN");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn("");
        stubRoles("SUPER_ADMIN");

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-70", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.CURRENT_ORG_NOT_FOUND, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcessV2_userNotFoundInCurrentOrgMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SUPER_ADMIN");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn("");
        stubRoles("SUPER_ADMIN");
        stubUserSearch("org1", "u1", false);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-71", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.USER_NOT_FOUND_IN_CURRENT_ORG, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcessV2_emptyUserRolesMarksTransferNotAllowed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SUPER_ADMIN");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn("");
        stubRoles(); // empty roles list

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-72", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.TRANSFER_NOT_ALLOWED, getCellString(uploaded.get(), 1, 5));
    }

    @Test
    void initiateBulkUserTransferProcessV2_migrateResponseNullMarksRowFailed() throws Exception {
        when(userMigrationService.getCompleteFrameworkDataFromUtil(anyString()))
                .thenReturn(frameworkData("org1", "Current Org", "org2", "Target Org"));
        when(serverProperties.getBulkUserMigrationNoRestrictionRoles()).thenReturn("SUPER_ADMIN");
        when(serverProperties.getBulkUserMigrationRestrictionRoles()).thenReturn("");
        when(serverProperties.getBulkUserMigrationStrictForwardPathAllowedRoles()).thenReturn("");
        stubRoles("SUPER_ADMIN");
        stubUserSearch("org1", "u1", true);
        when(profileService.migrateUser(anyMap(), anyString(), anyString())).thenReturn(null);

        byte[] wbBytes = buildWorkbook(Collections.singletonList(
                new String[]{"user@example.com", "Current Org <org1>", "Target Org <org2>", "false"}));
        String fileName = stubDownload(wbBytes);
        AtomicReference<byte[]> uploaded = stubUploadCapture(true);

        consumer.initiateBulkUserTransferProcessV2(message("REG-73", "org1", fileName, "token", "fw1"));

        assertEquals(Constants.FAILED_UPPERCASE, getCellString(uploaded.get(), 1, 4));
        assertEquals(Constants.USER_TRANSFER_FAILED, getCellString(uploaded.get(), 1, 5));
    }

    // ================= additional coverage: processRowWithStatusUpdate outer catch (reflection) =================

    @Test
    void processRowWithStatusUpdate_unexpectedExceptionMarksRowFailed() throws Exception {
        Row mockRow = mock(Row.class);
        when(mockRow.getCell(0)).thenThrow(new RuntimeException("cell read failure"));
        Sheet mockSheet = mock(Sheet.class);
        when(mockSheet.iterator()).thenReturn(Collections.<Row>emptyList().iterator());
        when(mockRow.getSheet()).thenReturn(mockSheet);
        Cell mockStatusCell = mock(Cell.class);
        Cell mockErrorCell = mock(Cell.class);
        when(mockRow.getCell(eq(4), any(Row.MissingCellPolicy.class))).thenReturn(mockStatusCell);
        when(mockRow.getCell(eq(5), any(Row.MissingCellPolicy.class))).thenReturn(mockErrorCell);

        Map<String, Set<String>> hierarchyMap = Collections.emptyMap();
        Map<String, String> channelMap = Collections.emptyMap();
        List<String> roles = Collections.singletonList(Constants.MDO_ADMIN);

        Object result = invokePrivate("processRowWithStatusUpdate",
                new Class[]{Row.class, Map.class, Map.class, String.class, String.class, List.class, int.class, int.class},
                mockRow, hierarchyMap, channelMap, "org1", "token", roles, 4, 5);

        assertEquals(false, result);
        verify(mockStatusCell).setCellValue(Constants.FAILED_UPPERCASE);
    }

    @Test
    void processRowWithStatusUpdateV2_unexpectedExceptionMarksRowFailed() throws Exception {
        Row mockRow = mock(Row.class);
        when(mockRow.getCell(0)).thenThrow(new RuntimeException("cell read failure"));
        Sheet mockSheet = mock(Sheet.class);
        when(mockSheet.iterator()).thenReturn(Collections.<Row>emptyList().iterator());
        when(mockRow.getSheet()).thenReturn(mockSheet);
        Cell mockStatusCell = mock(Cell.class);
        Cell mockErrorCell = mock(Cell.class);
        when(mockRow.getCell(eq(4), any(Row.MissingCellPolicy.class))).thenReturn(mockStatusCell);
        when(mockRow.getCell(eq(5), any(Row.MissingCellPolicy.class))).thenReturn(mockErrorCell);

        Map<String, Set<String>> hierarchyMap = Collections.emptyMap();
        Map<String, String> channelMap = Collections.emptyMap();
        List<String> roles = Collections.singletonList(Constants.MDO_ADMIN);
        Map<String, Map<String, Object>> orgCache = new HashMap<>();

        Object result = invokePrivate("processRowWithStatusUpdateV2",
                new Class[]{Row.class, Map.class, Map.class, String.class, String.class, List.class, int.class, int.class, Map.class},
                mockRow, hierarchyMap, channelMap, "org1", "token", roles, 4, 5, orgCache);

        assertEquals(false, result);
        verify(mockStatusCell).setCellValue(Constants.FAILED_UPPERCASE);
    }

    // ================= additional coverage: private helper branch combinations (reflection) =================

    @Test
    void buildOrgHierarchyMap_missingResultReturnsEmptyMap() throws Exception {
        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("someOtherKey", "value"); // non-empty but no RESULT key
        Object out = invokePrivate("buildOrgHierarchyMap", new Class[]{Map.class}, frameworkData);
        assertTrue(((Map<?, ?>) out).isEmpty());
    }

    @Test
    void buildOrgHierarchyMap_missingFrameworkReturnsEmptyMap() throws Exception {
        Map<String, Object> result = new HashMap<>();
        result.put("someKey", "value");
        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("result", result);
        Object out = invokePrivate("buildOrgHierarchyMap", new Class[]{Map.class}, frameworkData);
        assertTrue(((Map<?, ?>) out).isEmpty());
    }

    @Test
    void buildOrgHierarchyMap_missingCategoriesReturnsEmptyMap() throws Exception {
        Map<String, Object> framework = new HashMap<>();
        framework.put("someKey", "value");
        Map<String, Object> result = new HashMap<>();
        result.put("framework", framework);
        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("result", result);
        Object out = invokePrivate("buildOrgHierarchyMap", new Class[]{Map.class}, frameworkData);
        assertTrue(((Map<?, ?>) out).isEmpty());
    }

    @Test
    void buildOrgHierarchyMap_categoryWithEmptyTermsIsSkipped() throws Exception {
        Map<String, Object> category = new HashMap<>();
        category.put("terms", Collections.emptyList());
        Map<String, Object> framework = new HashMap<>();
        framework.put("categories", Collections.singletonList(category));
        Map<String, Object> result = new HashMap<>();
        result.put("framework", framework);
        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("result", result);

        Object out = invokePrivate("buildOrgHierarchyMap", new Class[]{Map.class}, frameworkData);
        assertTrue(((Map<?, ?>) out).isEmpty());
    }

    @Test
    void buildOrgHierarchyMap_termWithoutOrgIdIsSkipped() throws Exception {
        Map<String, Object> termWithoutOrgId = new HashMap<>(); // no additionalProperties -> extractOrgIdFromTerm returns null
        Map<String, Object> category = new HashMap<>();
        category.put("terms", Collections.singletonList(termWithoutOrgId));
        Map<String, Object> framework = new HashMap<>();
        framework.put("categories", Collections.singletonList(category));
        Map<String, Object> result = new HashMap<>();
        result.put("framework", framework);
        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("result", result);

        Object out = invokePrivate("buildOrgHierarchyMap", new Class[]{Map.class}, frameworkData);
        assertTrue(((Map<?, ?>) out).isEmpty());
    }

    @Test
    void buildOrgHierarchyMap_associationWithoutOrgIdIsNotAddedAsChild() throws Exception {
        Map<String, Object> assocWithoutOrgId = new HashMap<>();
        Map<String, Object> parentTerm = new HashMap<>();
        Map<String, Object> parentProps = new HashMap<>();
        parentProps.put("orgId", "orgParent");
        parentTerm.put("additionalProperties", parentProps);
        parentTerm.put("associations", Collections.singletonList(assocWithoutOrgId));

        Map<String, Object> category = new HashMap<>();
        category.put("terms", Collections.singletonList(parentTerm));
        Map<String, Object> framework = new HashMap<>();
        framework.put("categories", Collections.singletonList(category));
        Map<String, Object> result = new HashMap<>();
        result.put("framework", framework);
        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("result", result);

        Object out = invokePrivate("buildOrgHierarchyMap", new Class[]{Map.class}, frameworkData);
        @SuppressWarnings("unchecked")
        Map<String, Set<String>> hierarchyMap = (Map<String, Set<String>>) out;
        assertTrue(hierarchyMap.get("orgParent").isEmpty());
    }

    @Test
    void buildFullHierarchy_cycleStopsRevisitingSameNode() throws Exception {
        Map<String, Set<String>> immediateChildren = new HashMap<>();
        immediateChildren.put("orgA", new HashSet<>(Collections.singletonList("orgB")));
        immediateChildren.put("orgB", new HashSet<>(Collections.singletonList("orgA")));
        Set<String> allDescendants = new HashSet<>();
        Set<String> visited = new HashSet<>();

        invokePrivate("buildFullHierarchy", new Class[]{String.class, Map.class, Set.class, Set.class},
                "orgA", immediateChildren, allDescendants, visited);

        assertTrue(allDescendants.contains("orgB"));
        assertTrue(allDescendants.contains("orgA"));
    }

    @Test
    void buildOrgIdToChannelMap_missingResultReturnsEmptyMap() throws Exception {
        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("someOtherKey", "value");
        Object out = invokePrivate("buildOrgIdToChannelMap", new Class[]{Map.class}, frameworkData);
        assertTrue(((Map<?, ?>) out).isEmpty());
    }

    @Test
    void buildOrgIdToChannelMap_missingFrameworkReturnsEmptyMap() throws Exception {
        Map<String, Object> result = new HashMap<>();
        result.put("someKey", "value");
        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("result", result);
        Object out = invokePrivate("buildOrgIdToChannelMap", new Class[]{Map.class}, frameworkData);
        assertTrue(((Map<?, ?>) out).isEmpty());
    }

    @Test
    void buildOrgIdToChannelMap_missingCategoriesReturnsEmptyMap() throws Exception {
        Map<String, Object> framework = new HashMap<>();
        framework.put("someKey", "value");
        Map<String, Object> result = new HashMap<>();
        result.put("framework", framework);
        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("result", result);
        Object out = invokePrivate("buildOrgIdToChannelMap", new Class[]{Map.class}, frameworkData);
        assertTrue(((Map<?, ?>) out).isEmpty());
    }

    @Test
    void buildOrgIdToChannelMap_categoryWithEmptyTermsIsSkipped() throws Exception {
        Map<String, Object> category = new HashMap<>();
        category.put("terms", Collections.emptyList());
        Map<String, Object> framework = new HashMap<>();
        framework.put("categories", Collections.singletonList(category));
        Map<String, Object> result = new HashMap<>();
        result.put("framework", framework);
        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("result", result);
        Object out = invokePrivate("buildOrgIdToChannelMap", new Class[]{Map.class}, frameworkData);
        assertTrue(((Map<?, ?>) out).isEmpty());
    }

    @Test
    void buildOrgIdToChannelMap_termAndAssociationWithoutNameOrOrgIdAreSkipped() throws Exception {
        Map<String, Object> assocNoName = new HashMap<>();
        Map<String, Object> assocProps = new HashMap<>();
        assocProps.put("orgId", "assocOrg");
        assocNoName.put("additionalProperties", assocProps); // no "name" key -> assocOrgName null

        Map<String, Object> term = new HashMap<>();
        Map<String, Object> termProps = new HashMap<>();
        termProps.put("orgId", "termOrg");
        term.put("additionalProperties", termProps); // no "name" key -> orgName null
        term.put("associations", Collections.singletonList(assocNoName));

        Map<String, Object> category = new HashMap<>();
        category.put("terms", Collections.singletonList(term));
        Map<String, Object> framework = new HashMap<>();
        framework.put("categories", Collections.singletonList(category));
        Map<String, Object> result = new HashMap<>();
        result.put("framework", framework);
        Map<String, Object> frameworkData = new HashMap<>();
        frameworkData.put("result", result);

        Object out = invokePrivate("buildOrgIdToChannelMap", new Class[]{Map.class}, frameworkData);
        assertTrue(((Map<?, ?>) out).isEmpty());
    }

    @Test
    void findForwardPath_noChildrenReturnsFalse() throws Exception {
        Map<String, Set<String>> hierarchyMap = new HashMap<>();
        Set<String> visited = new HashSet<>();

        Object found = invokePrivate("findForwardPath",
                new Class[]{String.class, String.class, Map.class, Set.class}, "orgLeaf", "orgTarget", hierarchyMap, visited);

        assertEquals(false, found);
    }

    @Test
    void findForwardPath_multiLevelPathReturnsTrueViaRecursion() throws Exception {
        Map<String, Set<String>> hierarchyMap = new HashMap<>();
        hierarchyMap.put("orgA", new HashSet<>(Collections.singletonList("orgB")));
        hierarchyMap.put("orgB", new HashSet<>(Collections.singletonList("orgC")));
        Set<String> visited = new HashSet<>();

        Object found = invokePrivate("findForwardPath",
                new Class[]{String.class, String.class, Map.class, Set.class}, "orgA", "orgC", hierarchyMap, visited);

        assertEquals(true, found);
    }

    @Test
    void isInSameHierarchyPath_trueWhenTargetIsAncestorOfCurrent() throws Exception {
        Map<String, Set<String>> hierarchyMap = new HashMap<>();
        hierarchyMap.put("orgParent", new HashSet<>(Collections.singletonList("orgChild")));

        Object result = invokePrivate("isInSameHierarchyPath",
                new Class[]{String.class, String.class, Map.class}, "orgChild", "orgParent", hierarchyMap);

        assertEquals(true, result);
    }

    @Test
    void isAncestor_falseWhenKeyMatchesButDoesNotContainCurrentOrg() throws Exception {
        Map<String, Set<String>> ancestorMap = new HashMap<>();
        ancestorMap.put("orgX", new HashSet<>(Collections.singletonList("orgZ"))); // does not contain "orgY"

        Object result = invokePrivate("isAncestor",
                new Class[]{String.class, String.class, Map.class}, "orgX", "orgY", ancestorMap);

        assertEquals(false, result);
    }

    @Test
    void findOrAddColumn_skipsNullCellsWhileSearching() throws Exception {
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            XSSFSheet sheet = wb.createSheet();
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Email");
            // intentionally skip cell index 1 to leave a null cell gap
            header.createCell(2).setCellValue(Constants.PASCALCASESTATUS);

            Object index = invokePrivate("findOrAddColumn", new Class[]{Row.class, String.class}, header, Constants.PASCALCASESTATUS);

            assertEquals(2, index);
        }
    }

    @Test
    void isEmptyRow_blankCellTypeAndWhitespaceOnlyCellsAreTreatedAsEmpty() throws Exception {
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            XSSFSheet sheet = wb.createSheet();
            Row row = sheet.createRow(0);
            row.createCell(0, CellType.BLANK);
            Cell whitespaceCell = row.createCell(1);
            whitespaceCell.setCellValue("   ");

            Object result = invokePrivate("isEmptyRow", new Class[]{Row.class}, row);

            assertEquals(true, result);
        }
    }

    @Test
    void getCellStringValue_handlesStringAndDefaultCellTypes() throws Exception {
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            XSSFSheet sheet = wb.createSheet();
            Row row = sheet.createRow(0);
            Cell stringCell = row.createCell(0);
            stringCell.setCellValue("  Hello  ");
            Cell blankTypeCell = row.createCell(1, CellType.BLANK);

            Object stringResult = invokePrivate("getCellStringValue", new Class[]{Cell.class}, stringCell);
            Object blankResult = invokePrivate("getCellStringValue", new Class[]{Cell.class}, blankTypeCell);

            assertEquals("Hello", stringResult);
            assertEquals("", blankResult);
        }
    }

    @Test
    void extractOrgIdFromName_containsOpenBracketButNoClosingBracketReturnsInputUnchanged() throws Exception {
        Object out = invokePrivate("extractOrgIdFromName", new Class[]{String.class}, "Current Org <org1");
        assertEquals("Current Org <org1", out);
    }

    @Test
    void extractOrgIdFromName_emptyInputReturnsEmptyString() throws Exception {
        Object out = invokePrivate("extractOrgIdFromName", new Class[]{String.class}, "");
        assertEquals("", out);
    }

    @Test
    void extractOrgNameFromInput_containsOpenBracketButNoClosingBracketReturnsTrimmedInput() throws Exception {
        Object out = invokePrivate("extractOrgNameFromInput", new Class[]{String.class}, "  Target Org <org2  ");
        assertEquals("Target Org <org2", out);
    }

    @Test
    void extractOrgNameFromInput_emptyInputReturnsEmptyString() throws Exception {
        Object out = invokePrivate("extractOrgNameFromInput", new Class[]{String.class}, "");
        assertEquals("", out);
    }

    @Test
    void clearStatusErrorColumns_convertsFormulaCellsToBlank() throws Exception {
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            XSSFSheet sheet = wb.createSheet();
            sheet.createRow(0); // header row, skipped
            Row dataRow = sheet.createRow(1);
            Cell statusCell = dataRow.createCell(4);
            statusCell.setCellFormula("1+1");
            Cell errorCell = dataRow.createCell(5);
            errorCell.setCellFormula("2+2");

            invokePrivate("clearStatusErrorColumns", new Class[]{Sheet.class, int.class, int.class}, sheet, 4, 5);

            assertEquals(CellType.BLANK, statusCell.getCellType());
            assertEquals(CellType.BLANK, errorCell.getCellType());
        }
    }

    @Test
    void updateBulkTransferFilePathAndStatus_populatesFilePathWhenProvided() throws Exception {
        invokePrivate("updateBulkTransferFilePathAndStatus",
                new Class[]{String.class, String.class, String.class, String.class, int.class, int.class, int.class, String.class},
                "org1", "REG-60", "path/to/file.xlsx", Constants.COMPLETED, 0, 0, 0, null);

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        assertEquals("path/to/file.xlsx", captor.getValue().get(Constants.FILE_PATH));
    }

    @Test
    void updateBulkTransferFilePathAndStatus_cassandraExceptionIsSwallowed() throws Exception {
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("cassandra write failed"));

        invokePrivate("updateBulkTransferFilePathAndStatus",
                new Class[]{String.class, String.class, String.class, String.class, int.class, int.class, int.class, String.class},
                "org1", "REG-74", null, Constants.COMPLETED, 0, 0, 0, null);

        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void shutdownHook_exceptionDuringMessageProcessingIsLoggedAndLoopContinues() throws Exception {
        Logger mockLogger = mock(Logger.class);
        doThrow(new RuntimeException("logger boom")).when(mockLogger)
                .info(eq("Successfully processed message during shutdown: {}"), anyString());

        Field loggerField = UserMigrationBulkConsumer.class.getDeclaredField("logger");
        loggerField.setAccessible(true);
        loggerField.set(consumer, mockLogger);

        Field bufferField = UserMigrationBulkConsumer.class.getDeclaredField("messageBuffer");
        bufferField.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<String> buffer = (List<String>) bufferField.get(consumer);
        buffer.add("{\"identifier\":\"REG-75\",\"rootOrgId\":\"org1\"}");

        consumer.shutdownHook();

        verify(mockLogger).error(eq("Error processing message during shutdown: {}"), anyString(), any(Exception.class));
        assertTrue(buffer.isEmpty());
    }
}
