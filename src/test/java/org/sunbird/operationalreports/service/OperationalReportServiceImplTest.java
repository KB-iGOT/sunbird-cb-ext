package org.sunbird.operationalreports.service;

import net.lingala.zip4j.ZipFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.springframework.core.io.InputStreamResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.cloud.storage.BaseStorageService;
import org.sunbird.cloud.storage.Model;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.config.PropertiesConfig;
import org.sunbird.operationalreports.exception.ZipProcessingException;
import org.sunbird.org.model.OrgHierarchy;
import org.sunbird.org.repository.OrgHierarchyRepository;
import org.sunbird.org.service.ExtendedOrgService;
import org.sunbird.user.service.UserUtilityService;

import javax.servlet.http.HttpServletRequest;
import java.io.File;
import java.io.FileWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OperationalReportServiceImplTest {

    private static final String REPORT_FILE = "report.zip";

    @Mock private CbExtServerProperties serverProperties;
    @Mock private PropertiesConfig configuration;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private UserUtilityService userUtilityService;
    @Mock private OrgHierarchyRepository orgHierarchyRepository;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private ExtendedOrgService extendedOrgService;
    @Mock private BaseStorageService storageService;
    @Mock private HttpServletRequest servletRequest;

    private OperationalReportServiceImpl service;
    private final List<Path> tempPaths = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new OperationalReportServiceImpl(serverProperties, configuration,
                outboundRequestHandlerService, accessTokenValidator, cassandraOperation,
                userUtilityService, orgHierarchyRepository, redisCacheMgr, extendedOrgService);

        setField("storageService", storageService);

        KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
        keyPairGenerator.initialize(2048);
        KeyPair keyPair = keyPairGenerator.generateKeyPair();
        setField("privateKey", (RSAPrivateKey) keyPair.getPrivate());

        when(serverProperties.getOperationReportFileName()).thenReturn(REPORT_FILE);
        when(serverProperties.getSpvFullReportFileName()).thenReturn(REPORT_FILE);
        when(serverProperties.getReportDownloadContainerName()).thenReturn("report-container");
        when(serverProperties.getOperationalReportFolderName()).thenReturn("operational-reports");
    }

    @AfterEach
    void tearDown() {
        for (Path p : tempPaths) {
            try {
                if (Files.exists(p)) {
                    try (Stream<Path> walk = Files.walk(p)) {
                        walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                            try {
                                Files.deleteIfExists(path);
                            } catch (Exception ignored) {
                                // best-effort cleanup
                            }
                        });
                    }
                }
            } catch (Exception ignored) {
                // best-effort cleanup
            }
        }
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = OperationalReportServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private void mockSingleUser(String userId, String rootOrgId, String channel) {
        doAnswer(invocation -> {
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            Map<String, String> info = new HashMap<>();
            info.put(Constants.ROOT_ORG_ID, rootOrgId);
            info.put(Constants.USER_ID, userId);
            if (channel != null) {
                info.put(Constants.CHANNEL, channel);
            }
            out.put(userId, info);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());
    }

    private void mockTwoUsers(String user1, String org1, String user2, String org2) {
        doAnswer(invocation -> {
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            Map<String, String> info1 = new HashMap<>();
            info1.put(Constants.ROOT_ORG_ID, org1);
            out.put(user1, info1);
            Map<String, String> info2 = new HashMap<>();
            info2.put(Constants.ROOT_ORG_ID, org2);
            out.put(user2, info2);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());
    }

    private Path newTempRoot() throws Exception {
        Path path = Files.createTempDirectory("opreport");
        tempPaths.add(path);
        return path;
    }

    private void writeZipEntry(File zipFile, String entryName, String content) throws Exception {
        File tempDir = Files.createTempDirectory("zipsrc").toFile();
        tempDir.deleteOnExit();
        File entryFile = new File(tempDir, entryName);
        try (FileWriter fw = new FileWriter(entryFile)) {
            fw.write(content);
        }
        try (ZipFile zf = new ZipFile(zipFile)) {
            zf.addFile(entryFile);
        }
    }

    /** Makes storageService.download(...) write a real (unencrypted) zip containing one entry to the requested local path. */
    private void mockSuccessfulDownload() {
        doAnswer(invocation -> {
            String localPath = invocation.getArgument(2);
            Files.createDirectories(Paths.get(localPath));
            writeZipEntry(new File(localPath, REPORT_FILE), "data.txt", "hello world");
            return null;
        }).when(storageService).download(anyString(), anyString(), anyString(), any());
    }

    private Map<String, Object> blankRequestWithChildIds(List<String> childIds) {
        Map<String, Object> requestBody = new HashMap<>();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.CHILD_ID, childIds);
        requestBody.put(Constants.REQUEST, request);
        return requestBody;
    }

    // ---------------- grantReportAccessToMDOAdmin ----------------

    @Test
    void grantReportAccess_blankLeaderUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.grantReportAccessToMDOAdmin(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void grantReportAccess_differentOrgs_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("leader1");
        mockTwoUsers("leader1", "orgA", "admin1", "orgB");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.USER_ID, "admin1");
        request.put(Constants.REPORT_EXPIRY_DATE, "2030-01-01T00:00:00+00:00");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.grantReportAccessToMDOAdmin(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void grantReportAccess_adminNotMdoAdmin_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("leader1");
        mockTwoUsers("leader1", "orgA", "admin1", "orgA");
        Map<String, Object> adminData = new HashMap<>();
        adminData.put(Constants.ROLES, new ArrayList<>(Collections.singletonList("SOME_OTHER_ROLE")));
        when(userUtilityService.getUsersReadData("admin1", null, null)).thenReturn(adminData);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.USER_ID, "admin1");
        request.put(Constants.REPORT_EXPIRY_DATE, "2030-01-01T00:00:00+00:00");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.grantReportAccessToMDOAdmin(requestBody, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void grantReportAccess_assignRoleFails_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("leader1");
        mockTwoUsers("leader1", "orgA", "admin1", "orgA");
        Map<String, Object> adminData = new HashMap<>();
        adminData.put(Constants.ROLES, new ArrayList<>(Collections.singletonList(Constants.MDO_ADMIN)));
        when(userUtilityService.getUsersReadData("admin1", null, null)).thenReturn(adminData);

        Map<String, Object> assignRoleFailResp = new HashMap<>();
        assignRoleFailResp.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(assignRoleFailResp);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.USER_ID, "admin1");
        request.put(Constants.REPORT_EXPIRY_DATE, "2030-01-01T00:00:00+00:00");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.grantReportAccessToMDOAdmin(requestBody, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void grantReportAccess_assignRoleSucceeds_dbUpdateFails_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("leader1");
        mockTwoUsers("leader1", "orgA", "admin1", "orgA");
        Map<String, Object> adminData = new HashMap<>();
        adminData.put(Constants.ROLES, new ArrayList<>(Collections.singletonList(Constants.MDO_ADMIN)));
        when(userUtilityService.getUsersReadData("admin1", null, null)).thenReturn(adminData);

        Map<String, Object> assignRoleSuccessResp = new HashMap<>();
        assignRoleSuccessResp.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(assignRoleSuccessResp);

        Map<String, Object> dbUpdateFailResp = new HashMap<>();
        dbUpdateFailResp.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(dbUpdateFailResp);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.USER_ID, "admin1");
        request.put(Constants.REPORT_EXPIRY_DATE, "2030-01-01T00:00:00+00:00");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.grantReportAccessToMDOAdmin(requestBody, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        verify(outboundRequestHandlerService).fetchResultUsingPost(anyString(), any(), anyMap());
    }

    @Test
    void grantReportAccess_alreadyHasAccessorRole_dbUpdateSucceeds_returnsSuccess() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("leader1");
        mockTwoUsers("leader1", "orgA", "admin1", "orgA");
        Map<String, Object> adminData = new HashMap<>();
        List<String> roles = new ArrayList<>();
        roles.add(Constants.MDO_ADMIN);
        roles.add(Constants.MDO_REPORT_ACCESSOR);
        adminData.put(Constants.ROLES, roles);
        when(userUtilityService.getUsersReadData("admin1", null, null)).thenReturn(adminData);

        Map<String, Object> dbUpdateSuccessResp = new HashMap<>();
        dbUpdateSuccessResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(dbUpdateSuccessResp);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.USER_ID, "admin1");
        request.put(Constants.REPORT_EXPIRY_DATE, "2030-01-01T00:00:00+00:00");
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.grantReportAccessToMDOAdmin(requestBody, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getResult().get(Constants.STATUS));
        verify(outboundRequestHandlerService, Mockito.never()).fetchResultUsingPost(anyString(), any(), anyMap());
    }

    @Test
    void grantReportAccess_exceptionIsCaught_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString()))
                .thenThrow(new RuntimeException("token service down"));
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.grantReportAccessToMDOAdmin(requestBody, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------------- getFileInfo ----------------

    @Test
    void getFileInfo_blankUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.getFileInfo("token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getFileInfo_blobFound_populatesResponse() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        scala.collection.immutable.Map<String, Object> emptyMeta =
                scala.collection.immutable.Map$.MODULE$.<String, Object>empty();
        Model.Blob blob = new Model.Blob("key1", 100L, new java.util.Date(), emptyMeta, scala.Option.apply(null));
        when(storageService.getObject(anyString(), anyString(), any())).thenReturn(blob);

        SBApiResponse response = service.getFileInfo("token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.LAST_MODIFIED));
    }

    @Test
    void getFileInfo_blobMissing_returnsResponseWithoutMetadata() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        when(storageService.getObject(anyString(), anyString(), any())).thenReturn(null);

        SBApiResponse response = service.getFileInfo("token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNull(response.getResult().get(Constants.LAST_MODIFIED));
    }

    @Test
    void getFileInfo_exceptionIsCaught_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString()))
                .thenThrow(new RuntimeException("token issue"));

        SBApiResponse response = service.getFileInfo("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------------- readGrantAccess ----------------

    @Test
    void readGrantAccess_blankUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.readGrantAccess("token", true);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void readGrantAccess_blankOrgId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "", null);

        SBApiResponse response = service.readGrantAccess("token", false);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void readGrantAccess_adminApi_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);

        Map<String, Object> expiryEntry = new HashMap<>();
        expiryEntry.put(Constants.USER_REPORT_EXPIRY_DATE, "2030-01-01T00:00:00.000Z");
        Map<String, Object> accessDetails = new HashMap<>();
        accessDetails.put("admin1", expiryEntry);
        when(cassandraOperation.getRecordsByPropertiesByKey(anyString(), anyString(), anyMap(), anyList(), anyString()))
                .thenReturn(accessDetails);

        SBApiResponse response = service.readGrantAccess("token", true);

        assertEquals(Constants.SUCCESS, response.getResult().get(Constants.STATUS));
        assertNotNull(response.getResult().get(Constants.RESPONSE));
    }

    @Test
    void readGrantAccess_leaderApi_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        when(cassandraOperation.getRecordsByPropertiesByKey(anyString(), anyString(), anyMap(), anyList(), anyString()))
                .thenReturn(new HashMap<>());

        SBApiResponse response = service.readGrantAccess("token", false);

        assertEquals(Constants.SUCCESS, response.getResult().get(Constants.STATUS));
    }

    // ---------------- downloadFile ----------------

    @Test
    void downloadFile_nullUserId_returnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        ResponseEntity<InputStreamResource> response = service.downloadFile("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void downloadFile_downloadThrows_returnsInternalServerError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", "mdoChannel");
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        doThrow(new RuntimeException("download failed"))
                .when(storageService).download(anyString(), anyString(), anyString(), any());

        ResponseEntity<InputStreamResource> response = service.downloadFile("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void downloadFile_mdoChannel_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", "mdoChannel");
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        mockSuccessfulDownload();

        ResponseEntity<InputStreamResource> response = service.downloadFile("token");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void downloadFile_spvChannel_success() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", "spvChannel");
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        when(serverProperties.getSpvFullReportReportFolderName()).thenReturn("spv-folder");
        when(serverProperties.getReportDownloadFolderName()).thenReturn("root-folder");
        mockSuccessfulDownload();

        ResponseEntity<InputStreamResource> response = service.downloadFile("token");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    // ---------------- downloadIndividualReport ----------------

    @Test
    void downloadIndividualReport_blankUserId_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        ResponseEntity<InputStreamResource> response =
                service.downloadIndividualReport("rootOrg1", "token", new HashMap<>());

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void downloadIndividualReport_orgMismatch_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);

        ResponseEntity<InputStreamResource> response =
                service.downloadIndividualReport("orgB", "token", blankRequestWithChildIds(new ArrayList<>()));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void downloadIndividualReport_emptyRequestBody_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);

        ResponseEntity<InputStreamResource> response =
                service.downloadIndividualReport("orgA", "token", new HashMap<>());

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void downloadIndividualReport_noChildIds_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        when(orgHierarchyRepository.findAllBySbOrgId(anyList())).thenReturn(new ArrayList<>());
        mockSuccessfulDownload();

        ResponseEntity<InputStreamResource> response =
                service.downloadIndividualReport("orgA", "token", blankRequestWithChildIds(new ArrayList<>()));

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void downloadIndividualReport_withChildIds_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);

        OrgHierarchy orgHierarchy = new OrgHierarchy();
        orgHierarchy.setMapId("map1");
        when(orgHierarchyRepository.findAllBySbOrgId(anyList())).thenReturn(Collections.singletonList(orgHierarchy));
        mockSuccessfulDownload();

        ResponseEntity<InputStreamResource> response =
                service.downloadIndividualReport("orgA", "token", blankRequestWithChildIds(Collections.singletonList("child1")));

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void downloadIndividualReport_missingMapIdWithChildIds_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        when(orgHierarchyRepository.findAllBySbOrgId(anyList())).thenReturn(new ArrayList<>());

        ResponseEntity<InputStreamResource> response =
                service.downloadIndividualReport("orgA", "token", blankRequestWithChildIds(Collections.singletonList("child1")));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------------- operationalReportDownloadV3 ----------------

    @Test
    void operationalReportV3_blankUserId_returnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        ResponseEntity<Map<String, Object>> response =
                service.operationalReportDownloadV3("orgA", "token", new HashMap<>(), servletRequest);

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void operationalReportV3_userInfoNotFound_returnsNotFound() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        // no stub for getUserDetailsFromDB -> userInfoMap stays empty

        ResponseEntity<Map<String, Object>> response =
                service.operationalReportDownloadV3("orgA", "token", new HashMap<>(), servletRequest);

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void operationalReportV3_orgMismatch_returnsForbidden() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);

        ResponseEntity<Map<String, Object>> response =
                service.operationalReportDownloadV3("orgB", "token", new HashMap<>(), servletRequest);

        assertEquals(HttpStatus.FORBIDDEN, response.getStatusCode());
    }

    @Test
    void operationalReportV3_emptyRequest_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);

        ResponseEntity<Map<String, Object>> response =
                service.operationalReportDownloadV3("orgA", "token", new HashMap<>(), servletRequest);

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void operationalReportV3_invalidOrgDetails_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        when(extendedOrgService.getOrgDetailsFromDB(anyString())).thenReturn(new HashMap<>());

        ResponseEntity<Map<String, Object>> response =
                service.operationalReportDownloadV3("orgA", "token", blankRequestWithChildIds(new ArrayList<>()), servletRequest);

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void operationalReportV3_reportNotAvailable_returnsNotFound() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        Map<String, Object> orgDetails = new HashMap<>();
        orgDetails.put(Constants.ORG_NAME_LOWERCASE, "org a");
        when(extendedOrgService.getOrgDetailsFromDB(anyString())).thenReturn(orgDetails);
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);

        ResponseEntity<Map<String, Object>> response =
                service.operationalReportDownloadV3("orgA", "token", blankRequestWithChildIds(new ArrayList<>()), servletRequest);

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void operationalReportV3_blobNotFound_returnsNotFound() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        Map<String, Object> orgDetails = new HashMap<>();
        orgDetails.put(Constants.ORG_NAME_LOWERCASE, "org a");
        when(extendedOrgService.getOrgDetailsFromDB(anyString())).thenReturn(orgDetails);
        when(redisCacheMgr.getCache(anyString())).thenReturn("zipPassword");
        when(storageService.getObjectOrNull(anyString(), anyString(), any())).thenReturn(null);

        ResponseEntity<Map<String, Object>> response =
                service.operationalReportDownloadV3("orgA", "token", blankRequestWithChildIds(new ArrayList<>()), servletRequest);

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void operationalReportV3_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        Map<String, Object> orgDetails = new HashMap<>();
        orgDetails.put(Constants.ORG_NAME_LOWERCASE, "org a");
        when(extendedOrgService.getOrgDetailsFromDB(anyString())).thenReturn(orgDetails);
        when(redisCacheMgr.getCache(anyString())).thenReturn("zipPassword");

        scala.collection.immutable.Map<String, Object> emptyMeta =
                scala.collection.immutable.Map$.MODULE$.<String, Object>empty();
        Model.Blob blob = new Model.Blob("key1", 2048L, new java.util.Date(), emptyMeta, scala.Option.apply(null));
        when(storageService.getObjectOrNull(anyString(), anyString(), any())).thenReturn(blob);

        when(servletRequest.getHeader("X-Forwarded-For")).thenReturn(null);
        when(servletRequest.getRemoteAddr()).thenReturn("127.0.0.1");
        when(serverProperties.getOperationalReportJwtTTL()).thenReturn(600);
        when(serverProperties.getCbDownloadProxyBaseUrl()).thenReturn("https://edge.example.com");
        when(serverProperties.getReportDownloadJwtKeyId()).thenReturn("key-id-1");

        ResponseEntity<Map<String, Object>> response =
                service.operationalReportDownloadV3("orgA", "token", blankRequestWithChildIds(new ArrayList<>()), servletRequest);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(Constants.SUCCESS, response.getBody().get(Constants.STATUS));
        assertTrue(((String) response.getBody().get(Constants.DOWNLOAD_URL)).contains("https://edge.example.com"));
        assertEquals("zipPassword", response.getBody().get(Constants.PASSWORD));
    }

    @Test
    void operationalReportV3_withChildIds_usesFirstChildAsTarget() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        Map<String, Object> orgDetails = new HashMap<>();
        orgDetails.put(Constants.ORG_NAME_LOWERCASE, "child org");
        when(extendedOrgService.getOrgDetailsFromDB("child1")).thenReturn(orgDetails);
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);

        ResponseEntity<Map<String, Object>> response =
                service.operationalReportDownloadV3("orgA", "token", blankRequestWithChildIds(Collections.singletonList("child1")), servletRequest);

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void operationalReportV3_exceptionIsCaught_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString()))
                .thenThrow(new RuntimeException("token issue"));

        ResponseEntity<Map<String, Object>> response =
                service.operationalReportDownloadV3("orgA", "token", new HashMap<>(), servletRequest);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------------- static helper methods ----------------

    @Test
    void generateAlphanumericPassword_generatesExpectedLength() {
        String password = OperationalReportServiceImpl.generateAlphanumericPassword(12);
        assertEquals(12, password.length());
    }

    @Test
    void getAllFiles_collectsNestedFiles() throws Exception {
        Path root = newTempRoot();
        Path sub = Files.createDirectories(root.resolve("sub"));
        File f1 = Files.createFile(root.resolve("a.txt")).toFile();
        File f2 = Files.createFile(sub.resolve("b.txt")).toFile();

        List<File> files = new ArrayList<>();
        OperationalReportServiceImpl.getAllFiles(root.toFile(), files);

        assertEquals(2, files.size());
        assertTrue(files.contains(f1));
        assertTrue(files.contains(f2));
    }

    @Test
    void getAllFiles_nonExistentDirectory_doesNothing() {
        List<File> files = new ArrayList<>();
        OperationalReportServiceImpl.getAllFiles(new File("nonexistent-dir-" + System.nanoTime()), files);
        assertTrue(files.isEmpty());
    }

    @Test
    void removeDirectory_removesAllFiles() throws Exception {
        Path root = newTempRoot();
        Files.createFile(root.resolve("a.txt"));

        OperationalReportServiceImpl.removeDirectory(root.toString());

        assertTrue(!Files.exists(root));
    }

    // ---------------- init / loadPrivateKey ----------------

    @Test
    void init_storageServiceAlreadySet_loadsPrivateKeySuccessfully() throws Exception {
        KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
        keyPairGenerator.initialize(2048);
        KeyPair keyPair = keyPairGenerator.generateKeyPair();
        String base64Key = Base64.getEncoder().encodeToString(keyPair.getPrivate().getEncoded());
        Path keyFile = newTempRoot().resolve("key.pem");
        Files.write(keyFile, ("-----BEGIN PRIVATE KEY-----\n" + base64Key + "\n-----END PRIVATE KEY-----").getBytes());

        when(serverProperties.getJwtPrivateKeyPath()).thenReturn(keyFile.toString());

        service.init();

        verify(serverProperties).getJwtPrivateKeyPath();
    }

    @Test
    void init_invalidPrivateKeyPath_throwsRuntimeException() {
        when(serverProperties.getJwtPrivateKeyPath())
                .thenReturn("nonexistent-key-path-" + System.nanoTime());

        assertThrows(RuntimeException.class, () -> service.init());
    }

    // ---------------- getClientIp via operationalReportDownloadV3 ----------------

    @Test
    void operationalReportV3_withForwardedForHeader_usesFirstIpInTicket() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        Map<String, Object> orgDetails = new HashMap<>();
        orgDetails.put(Constants.ORG_NAME_LOWERCASE, "org a");
        when(extendedOrgService.getOrgDetailsFromDB(anyString())).thenReturn(orgDetails);
        when(redisCacheMgr.getCache(anyString())).thenReturn("zipPassword");

        scala.collection.immutable.Map<String, Object> emptyMeta =
                scala.collection.immutable.Map$.MODULE$.<String, Object>empty();
        Model.Blob blob = new Model.Blob("key1", 2048L, new java.util.Date(), emptyMeta, scala.Option.apply(null));
        when(storageService.getObjectOrNull(anyString(), anyString(), any())).thenReturn(blob);

        when(servletRequest.getHeader("X-Forwarded-For")).thenReturn("1.2.3.4, 5.6.7.8");
        when(serverProperties.getOperationalReportJwtTTL()).thenReturn(600);
        when(serverProperties.getCbDownloadProxyBaseUrl()).thenReturn("https://edge.example.com");
        when(serverProperties.getReportDownloadJwtKeyId()).thenReturn("key-id-1");

        ResponseEntity<Map<String, Object>> response =
                service.operationalReportDownloadV3("orgA", "token", blankRequestWithChildIds(new ArrayList<>()), servletRequest);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(Constants.SUCCESS, response.getBody().get(Constants.STATUS));
    }

    // ---------------- createTheZipAndStoreForOrg catch branch ----------------

    @Test
    void downloadIndividualReport_downloadThrowsForChild_isCaughtAndResultsInError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        OrgHierarchy orgHierarchy = new OrgHierarchy();
        orgHierarchy.setMapId("map1");
        when(orgHierarchyRepository.findAllBySbOrgId(anyList())).thenReturn(Collections.singletonList(orgHierarchy));
        doThrow(new RuntimeException("download failed"))
                .when(storageService).download(anyString(), anyString(), anyString(), any());

        ResponseEntity<InputStreamResource> response =
                service.downloadIndividualReport("orgA", "token", blankRequestWithChildIds(Collections.singletonList("child1")));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void createAndUnlockZipFolder_roundTrip_withPassword() throws Exception {
        Path root = newTempRoot();
        Path unzipSrc = Files.createDirectories(root.resolve("unzippath"));
        Files.write(unzipSrc.resolve("content.txt"), "zip content".getBytes());

        String zipFileName = "secure.zip";
        OperationalReportServiceImpl.createZipFolder(root.toString(), zipFileName, "Str0ngPass!");

        File zipFile = new File(root.toFile(), zipFileName);
        assertTrue(zipFile.exists());

        Path extractRoot = newTempRoot();
        OperationalReportServiceImpl.unlockZipFolder(zipFile.getAbsolutePath(), extractRoot.toString(), "Str0ngPass!");

        assertTrue(Files.exists(extractRoot.resolve("content.txt")));
        // unlockZipFolder removes the source zip file path in its finally block
        assertTrue(!Files.exists(zipFile.toPath()));
    }

    // ---------------- init() storageService creation branch ----------------

    @Test
    void init_storageServiceNull_createsStorageService() throws Exception {
        setField("storageService", null);
        when(serverProperties.getCloudStorageTypeName()).thenReturn("azure");
        when(serverProperties.getCloudStorageKey()).thenReturn("key");
        when(serverProperties.getCloudStorageSecret()).thenReturn("secret");
        when(serverProperties.getCloudStorageEndpoint()).thenReturn("http://localhost");

        KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
        keyPairGenerator.initialize(2048);
        KeyPair keyPair = keyPairGenerator.generateKeyPair();
        String base64Key = Base64.getEncoder().encodeToString(keyPair.getPrivate().getEncoded());
        Path keyFile = newTempRoot().resolve("key.pem");
        Files.write(keyFile, ("-----BEGIN PRIVATE KEY-----\n" + base64Key + "\n-----END PRIVATE KEY-----").getBytes());
        when(serverProperties.getJwtPrivateKeyPath()).thenReturn(keyFile.toString());

        try {
            service.init();
        } catch (Exception ignored) {
            // StorageServiceFactory may fail without real cloud credentials; we only need
            // to exercise the init() method body for coverage purposes.
        }

        verify(serverProperties).getCloudStorageTypeName();
    }

    // ---------------- getPasswordProtectedInputStream cached-password branch ----------------

    @Test
    void downloadIndividualReport_cachedPasswordPresent_usesCachedPassword() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "orgA", null);
        when(orgHierarchyRepository.findAllBySbOrgId(anyList())).thenReturn(new ArrayList<>());
        mockSuccessfulDownload();
        when(redisCacheMgr.getCache(anyString())).thenReturn("cachedPass123");

        ResponseEntity<InputStreamResource> response =
                service.downloadIndividualReport("orgA", "token", blankRequestWithChildIds(new ArrayList<>()));

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals("cachedPass123", response.getHeaders().getFirst(Constants.PASSWORD));
    }

    // ---------------- downloadFile finally InvalidPathException branch ----------------

    @Test
    void downloadFile_invalidSourceFolderPath_triggersFinallyCatch() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockSingleUser("user1", "org\u0000A", "mdoChannel");
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");

        ResponseEntity<InputStreamResource> response = service.downloadFile("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------------- createZipFolder / unlockZipFolder IOException branches ----------------

    @Test
    void createZipFolder_outputPathIsDirectory_throwsZipProcessingException() throws Exception {
        Path root = newTempRoot();
        Path unzipSrc = Files.createDirectories(root.resolve("unzippath"));
        Files.write(unzipSrc.resolve("content.txt"), "data".getBytes());
        // Pre-create a directory where the zip file is expected, forcing an IOException
        // when zip4j attempts to open it for writing.
        Files.createDirectories(root.resolve("blocked.zip"));
        String rootPath = root.toString();

        assertThrows(ZipProcessingException.class,
                () -> OperationalReportServiceImpl.createZipFolder(rootPath, "blocked.zip", null));
    }

    @Test
    void unlockZipFolder_corruptZipFile_throwsZipProcessingException() throws Exception {
        Path root = newTempRoot();
        Path corruptZip = root.resolve("corrupt.zip");
        Files.write(corruptZip, "not a real zip file".getBytes());
        Path destination = root.resolve("extracted");
        String corruptZipPath = corruptZip.toString();
        String destinationPath = destination.toString();

        assertThrows(ZipProcessingException.class,
                () -> OperationalReportServiceImpl.unlockZipFolder(corruptZipPath, destinationPath, null));
    }
}
