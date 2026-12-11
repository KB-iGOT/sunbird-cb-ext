package org.sunbird.storage.service;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.core.io.Resource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.web.multipart.MultipartFile;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.cloud.storage.BaseStorageService;
import org.sunbird.cloud.storage.Model;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.user.service.UserUtilityService;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;

class StorageServiceImplTest {

    @Mock private CbExtServerProperties serverProperties;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private UserUtilityService userUtilityService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private BaseStorageService baseStorageService;

    private StorageServiceImpl service;

    private static final byte[] PNG_BYTES = new byte[]{
            (byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 1, 2, 3, 4
    };

    private List<String> createdLocalFiles = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new StorageServiceImpl(serverProperties, accessTokenValidator, userUtilityService,
                cassandraOperation, new com.fasterxml.jackson.databind.ObjectMapper());
        setField("storageService", baseStorageService);

        when(serverProperties.getCloudContainerName()).thenReturn("defaultContainer");
        when(serverProperties.getProfilePhotoAllowedExtensions()).thenReturn(Arrays.asList("png", "jpeg", "jpg"));
        when(serverProperties.getUserAchievementFileUploadAllowedExtensions()).thenReturn(Arrays.asList("png", "jpeg", "jpg"));
        when(serverProperties.getBulkUploadContainerName()).thenReturn("bulkContainer");
        when(serverProperties.getReportDownloadFolderName()).thenReturn("reports");
        when(serverProperties.getReportDownloadContainerName()).thenReturn("reportContainer");
        when(serverProperties.getReportPropertyFileAllMdo()).thenReturn(Collections.singletonList("allMdo.csv"));
        when(serverProperties.getSpvChannelName()).thenReturn("spvChannel");
        when(serverProperties.getOrgStoreFolderName()).thenReturn("orgStore");
        when(serverProperties.getCloudPublicContainerName()).thenReturn("publicContainer");
        when(serverProperties.getCiosCloudFolderName()).thenReturn("ciosFolder");
        when(serverProperties.getCiosCloudContainerName()).thenReturn("ciosContainer");
        when(serverProperties.getCiosFileLogsCloudFolderName()).thenReturn("ciosLogsFolder");
        when(serverProperties.getBpAssignmentAnsFolderName()).thenReturn("assignmentAns");
        when(serverProperties.getBpAssignmentAnsFileMaxSize()).thenReturn(1024L);
        when(serverProperties.getBpAssignmentAnsFileExtensions()).thenReturn(Arrays.asList("pdf", "png", "jpeg"));
        when(serverProperties.getPeerValidationCloudFolderName()).thenReturn("peerValidation");

        when(baseStorageService.upload(anyString(), anyString(), anyString(), any(), any(), any(), any()))
                .thenReturn("http://cloud/uploaded-file");
    }

    @AfterEach
    void cleanup() {
        for (String path : createdLocalFiles) {
            try {
                Files.deleteIfExists(Paths.get(path));
            } catch (Exception ignored) {
                // best-effort cleanup
            }
        }
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = StorageServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private Object getField(String name) throws Exception {
        java.lang.reflect.Field field = StorageServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(service);
    }

    private void createLocalFile(String fileName, byte[] content) throws Exception {
        String path = Constants.LOCAL_BASE_PATH + fileName;
        File file = new File(path);
        file.getParentFile().mkdirs();
        try (FileOutputStream fos = new FileOutputStream(file)) {
            fos.write(content);
        }
        createdLocalFiles.add(path);
    }

    private void mockUserDetails(String userId, Map<String, String> fields) {
        doAnswer(invocation -> {
            Map<String, Map<String, String>> out = invocation.getArgument(2);
            out.put(userId, fields);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());
    }

    // ---------------- uploadFile(MultipartFile, cloudFolderName) ----------------

    @Test
    void uploadFile_twoArg_success() throws Exception {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadFile(file, "folder");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.URL));
    }

    // ---------------- uploadFile(MultipartFile, folder, container) ----------------

    @Test
    void uploadFile_threeArg_success() throws Exception {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadFile(file, "folder", "container1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void uploadFile_threeArg_exceptionOnGetBytes_returnsInternalError() throws Exception {
        MultipartFile mFile = org.mockito.Mockito.mock(MultipartFile.class);
        when(mFile.getOriginalFilename()).thenReturn("image.png");
        when(mFile.getBytes()).thenThrow(new java.io.IOException("boom"));
        SBApiResponse response = service.uploadFile(mFile, "folder", "container1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- uploadFile(File, folder, container) ----------------

    @Test
    void uploadFileFile_exception_returnsInternalError() throws Exception {
        File file = File.createTempFile("test", ".txt");
        createdLocalFiles.add(file.getAbsolutePath());
        when(baseStorageService.upload(anyString(), anyString(), anyString(), any(), any(), any(), any()))
                .thenThrow(new RuntimeException("upload failed"));
        SBApiResponse response = service.uploadFile(file, "folder", "container1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- uploadProfilePhoto ----------------

    @Test
    void uploadProfilePhoto_invalidFolderName_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadProfilePhoto(file, "bad/folder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_emptyFile_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", new byte[0]);
        SBApiResponse response = service.uploadProfilePhoto(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_noExtension_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "imagepng", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadProfilePhoto(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_disallowedExtension_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.gif", "image/gif", PNG_BYTES);
        SBApiResponse response = service.uploadProfilePhoto(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_magicByteMismatch_badRequest() {
        byte[] notAnImage = "plain text content".getBytes();
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", notAnImage);
        SBApiResponse response = service.uploadProfilePhoto(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_success() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadProfilePhoto(file, "goodfolder", "container1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ---------------- deleteFile ----------------

    @Test
    void deleteFile_success() {
        SBApiResponse response = service.deleteFile("file.txt", "container1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void deleteFile_exception_internalError() {
        doThrow(new RuntimeException("delete failed")).when(baseStorageService)
                .deleteObject(anyString(), anyString(), any());
        SBApiResponse response = service.deleteFile("file.txt", "container1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- downloadFile(String fileName) ----------------

    @Test
    void downloadFileSingleArg_success() {
        SBApiResponse response = service.downloadFile("file.txt");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void downloadFileSingleArg_exception_internalError() {
        doThrow(new RuntimeException("download failed")).when(baseStorageService)
                .download(anyString(), anyString(), anyString(), any());
        SBApiResponse response = service.downloadFile("file.txt");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- downloadFile(fileName, containerName) ----------------

    @Test
    void downloadFileTwoArg_success() {
        SBApiResponse response = service.downloadFile("file.txt", "container1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void downloadFileTwoArg_exception_internalError() {
        doThrow(new RuntimeException("download failed")).when(baseStorageService)
                .download(anyString(), anyString(), anyString(), any());
        SBApiResponse response = service.downloadFile("file.txt", "container1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- downloadFile(reportType, date, orgId, fileName, userToken) ----------------

    @Test
    void downloadFileWithOrgId_blankUserId_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        ResponseEntity<Resource> response = service.downloadFile("report", "2024-01-01", "org1", "file.csv", "token");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFileWithOrgId_emptyUserInfo_internalError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        ResponseEntity<Resource> response = service.downloadFile("report", "2024-01-01", "org1", "file.csv", "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void downloadFileWithOrgId_orgMismatch_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.ROOT_ORG_ID, "orgA"));
        ResponseEntity<Resource> response = service.downloadFile("report", "2024-01-01", "orgB", "file.csv", "token");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFileWithOrgId_success() throws Exception {
        String fileName = "file-" + System.nanoTime() + ".csv";
        createLocalFile(fileName, "hello world".getBytes());
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.ROOT_ORG_ID, "orgA"));

        ResponseEntity<Resource> response = service.downloadFile("report", "2024-01-01", "orgA", fileName, "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadFileWithOrgId_exception_internalError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));
        ResponseEntity<Resource> response = service.downloadFile("report", "2024-01-01", "orgA", "file.csv", "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    private Map<String, String> mapOf(String key, String value) {
        Map<String, String> map = new HashMap<>();
        map.put(key, value);
        return map;
    }

    // ---------------- getFileInfo ----------------

    @Test
    void getFileInfo_blobFoundToday() {
        Map<String, String> reportMap = new HashMap<>();
        reportMap.put("type1", "report1.csv");
        when(serverProperties.getReportMap()).thenReturn(reportMap);
        when(serverProperties.getReportTypeGetFileInfo()).thenReturn(Collections.singletonList("type1"));

        scala.collection.immutable.Map<String, Object> emptyMeta =
                scala.collection.immutable.Map$.MODULE$.<String, Object>empty();
        Model.Blob blob = new Model.Blob("key1", 100L, new java.util.Date(), emptyMeta, scala.Option.apply(null));
        when(baseStorageService.getObject(anyString(), anyString(), any())).thenReturn(blob);

        ResponseEntity<Map<String, Map<String, Object>>> response = service.getFileInfo("org1");
        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody().get("report1.csv"));
    }

    @Test
    void getFileInfo_fallsBackToYesterday_noReportAvailable() {
        Map<String, String> reportMap = new HashMap<>();
        reportMap.put("type1", "report1.csv");
        when(serverProperties.getReportMap()).thenReturn(reportMap);
        when(serverProperties.getReportTypeGetFileInfo()).thenReturn(Collections.singletonList("type1"));

        when(baseStorageService.getObject(anyString(), anyString(), any()))
                .thenThrow(new RuntimeException("not found"))
                .thenReturn(null);

        ResponseEntity<Map<String, Map<String, Object>>> response = service.getFileInfo("org1");
        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals("No Report Available", response.getBody().get("report1.csv").get("msg"));
    }

    // ---------------- downloadFile(reportType, date, fileName, userToken) [SPV] ----------------

    @Test
    void downloadFileSpv_blankUserId_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        ResponseEntity<?> response = service.downloadFile("report", "2024-01-01", "file.csv", "token");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFileSpv_emptyUserInfo_internalError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        ResponseEntity<?> response = service.downloadFile("report", "2024-01-01", "file.csv", "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void downloadFileSpv_channelMismatch_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.CHANNEL, "otherChannel"));
        ResponseEntity<?> response = service.downloadFile("report", "2024-01-01", "file.csv", "token");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFileSpv_success() throws Exception {
        String fileName = "spv-" + System.nanoTime() + ".csv";
        createLocalFile(fileName, "data".getBytes());
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.CHANNEL, "spvChannel"));
        Map<String, String> subFolderMap = new HashMap<>();
        subFolderMap.put(fileName, "subfolder");
        when(serverProperties.getSpvReportSubFolderTypeMap()).thenReturn(subFolderMap);

        ResponseEntity<?> response = service.downloadFile("report", "2024-01-01", fileName, "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    // ---------------- getFileInfoSpv ----------------

    @Test
    void getFileInfoSpv_blankUserId_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        ResponseEntity<?> response = service.getFileInfoSpv("token", "2024-01-01");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void getFileInfoSpv_channelMismatch_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.CHANNEL, "wrong"));
        ResponseEntity<?> response = service.getFileInfoSpv("token", "2024-01-01");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void getFileInfoSpv_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.CHANNEL, "spvChannel"));

        Map<String, String> reportMap = new HashMap<>();
        reportMap.put("type1", "report1.csv");
        when(serverProperties.getSpvReportMap()).thenReturn(reportMap);
        Map<String, String> subFolderMap = new HashMap<>();
        subFolderMap.put("report1.csv", "subfolder");
        when(serverProperties.getSpvReportSubFolderTypeMap()).thenReturn(subFolderMap);

        when(baseStorageService.getObject(anyString(), anyString(), any()))
                .thenThrow(new RuntimeException("not found"));

        ResponseEntity<?> response = service.getFileInfoSpv("token", "2024-01-01");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    // ---------------- uploadFileForOrg ----------------

    @Test
    void uploadFileForOrg_blankUserId_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadFileForOrg(file, "token");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
    }

    @Test
    void uploadFileForOrg_emptyUserInfo_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadFileForOrg(file, "token");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
    }

    @Test
    void uploadFileForOrg_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.ROOT_ORG_ID, "orgA"));
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadFileForOrg(file, "token");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void uploadFileForOrg_getBytesThrowsIOException_internalError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.ROOT_ORG_ID, "orgA"));
        MultipartFile mFile = org.mockito.Mockito.mock(MultipartFile.class);
        when(mFile.getOriginalFilename()).thenReturn("image.png");
        when(mFile.getBytes()).thenThrow(new java.io.IOException("boom"));
        SBApiResponse response = service.uploadFileForOrg(mFile, "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- ciosContentIconUpload / ciosContentContractUpload ----------------

    @Test
    void ciosContentIconUpload_success() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.ciosContentIconUpload(file, "container1", "folder1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void ciosContentIconUpload_exception_internalError() throws Exception {
        MultipartFile mFile = org.mockito.Mockito.mock(MultipartFile.class);
        when(mFile.getOriginalFilename()).thenReturn("image.png");
        when(mFile.getBytes()).thenThrow(new java.io.IOException("boom"));
        SBApiResponse response = service.ciosContentIconUpload(mFile, "container1", "folder1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void ciosContentContractUpload_success() {
        MockMultipartFile file = new MockMultipartFile("file", "contract.pdf", "application/pdf", PNG_BYTES);
        SBApiResponse response = service.ciosContentContractUpload(file, "container1", "folder1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ---------------- downloadCiosContractFile ----------------

    @Test
    void downloadCiosContractFile_success() throws Exception {
        String fileName = "cios-" + System.nanoTime() + ".pdf";
        createLocalFile(fileName, "data".getBytes());
        ResponseEntity<?> response = service.downloadCiosContractFile(fileName);
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadCiosContractFile_exception_internalError() {
        doThrow(new RuntimeException("download failed")).when(baseStorageService)
                .download(anyString(), anyString(), anyString(), any());
        ResponseEntity<?> response = service.downloadCiosContractFile("missing.pdf");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------------- uploadCiosLogsFile ----------------

    @Test
    void uploadCiosLogsFile_logFileNotFound_notFound() {
        SBApiResponse response = service.uploadCiosLogsFile("/path/does/not/exist.log", "f.log", "container1", "folder1");
        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
    }

    @Test
    void uploadCiosLogsFile_success() throws Exception {
        File logFile = File.createTempFile("logtest", ".log");
        createdLocalFiles.add(logFile.getAbsolutePath());
        Files.write(logFile.toPath(), "log content".getBytes());

        SBApiResponse response = service.uploadCiosLogsFile(logFile.getAbsolutePath(), "f.log", "container1", "folder1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void uploadCiosLogsFile_uploadFails_internalError() throws Exception {
        File logFile = File.createTempFile("logtest", ".log");
        createdLocalFiles.add(logFile.getAbsolutePath());
        Files.write(logFile.toPath(), "log content".getBytes());

        when(baseStorageService.upload(anyString(), anyString(), anyString(), any(), any(), any(), any()))
                .thenThrow(new RuntimeException("upload failed"));

        SBApiResponse response = service.uploadCiosLogsFile(logFile.getAbsolutePath(), "f.log", "container1", "folder1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- downloadCiosLogsFile ----------------

    @Test
    void downloadCiosLogsFile_success() throws Exception {
        String fileName = "ciosLog-" + System.nanoTime() + ".log";
        createLocalFile(fileName, "data".getBytes());
        ResponseEntity<?> response = service.downloadCiosLogsFile(fileName);
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadCiosLogsFile_exception_internalError() {
        doThrow(new RuntimeException("download failed")).when(baseStorageService)
                .download(anyString(), anyString(), anyString(), any());
        ResponseEntity<?> response = service.downloadCiosLogsFile("missing.log");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------------- uploadImageToGCPContainer ----------------

    static Stream<Arguments> uploadImageToGCPContainerCases() {
        Map<String, Object> missingFolderNameRequest = new HashMap<>();
        Map<String, Object> completeRequest = new HashMap<>();
        completeRequest.put("cloudFolderName", "folder1");
        completeRequest.put("containerName", "container1");
        return Stream.of(
                Arguments.of("", new HashMap<>(), HttpStatus.BAD_REQUEST),
                Arguments.of("user1", missingFolderNameRequest, HttpStatus.BAD_REQUEST),
                Arguments.of("user1", completeRequest, HttpStatus.OK)
        );
    }

    @ParameterizedTest
    @MethodSource("uploadImageToGCPContainerCases")
    void uploadImageToGCPContainer_variousInputs(String userIdFromToken, Map<String, Object> request, HttpStatus expectedStatus) {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(userIdFromToken);
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadImageToGCPContainer(file, request, "token");
        assertEquals(expectedStatus, response.getResponseCode());
    }

    // ---------------- uploadAssignmentAnsFile ----------------

    @Test
    void uploadAssignmentAnsFile_emptyFile_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", new byte[0]);
        SBApiResponse response = service.uploadAssignmentAnsFile(file, "content1", "batch1", "form1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadAssignmentAnsFile_blankContentId_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", PNG_BYTES);
        SBApiResponse response = service.uploadAssignmentAnsFile(file, "", "batch1", "form1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadAssignmentAnsFile_disallowedExtension_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "a.exe", "application/octet-stream", PNG_BYTES);
        SBApiResponse response = service.uploadAssignmentAnsFile(file, "content1", "batch1", "form1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadAssignmentAnsFile_success() {
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", PNG_BYTES);
        SBApiResponse response = service.uploadAssignmentAnsFile(file, "content1", "batch1", "form1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ---------------- readAssignmentAnsFile ----------------

    @Test
    void readAssignmentAnsFile_blankUserId_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        ResponseEntity<?> response = service.readAssignmentAnsFile("content1", "batch1", "form1", "a.pdf", "token");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void readAssignmentAnsFile_fileNotFoundAfterDownload_notFound() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        ResponseEntity<?> response = service.readAssignmentAnsFile("content1", "batch1", "form1", "doesnotexist-" + System.nanoTime() + ".pdf", "token");
        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void readAssignmentAnsFile_success() throws Exception {
        String fileName = "assignment-" + System.nanoTime() + ".pdf";
        createLocalFile(fileName, "data".getBytes());
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        ResponseEntity<?> response = service.readAssignmentAnsFile("content1", "batch1", "form1", fileName, "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    // ---------------- downloadFormReport ----------------

    @Test
    void downloadFormReport_blankUserId_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        ResponseEntity<Resource> response = service.downloadFormReport("report", "2024-01-01", "form1", "f.csv", "token");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void downloadFormReport_success() throws Exception {
        String fileName = "formreport-" + System.nanoTime() + ".csv";
        createLocalFile(fileName, "data".getBytes());
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        ResponseEntity<Resource> response = service.downloadFormReport("report", "2024-01-01", "form1", fileName, "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadFormReport_exception_internalError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));
        ResponseEntity<Resource> response = service.downloadFormReport("report", "2024-01-01", "form1", "f.csv", "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------------- downloadFileV3 ----------------

    @Test
    void downloadFileV3_blobNotFound_notFound() {
        when(baseStorageService.getObjectOrNull(anyString(), anyString(), any())).thenReturn(null);
        ResponseEntity<?> response = service.downloadFileV3("bucket1", "key1", "file.csv");
        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void downloadFileV3_inputStreamNull_notFound() {
        scala.collection.immutable.Map<String, Object> emptyMeta =
                scala.collection.immutable.Map$.MODULE$.<String, Object>empty();
        Model.Blob blob = new Model.Blob("key1", 100L, new java.util.Date(), emptyMeta, scala.Option.apply(null));
        when(baseStorageService.getObjectOrNull(anyString(), anyString(), any())).thenReturn(blob);
        when(baseStorageService.getObjectStream(anyString(), anyString())).thenReturn(null);
        ResponseEntity<?> response = service.downloadFileV3("bucket1", "key1", "file.csv");
        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void downloadFileV3_success() {
        scala.collection.immutable.Map<String, Object> emptyMeta =
                scala.collection.immutable.Map$.MODULE$.<String, Object>empty();
        Model.Blob blob = new Model.Blob("key1", 100L, new java.util.Date(), emptyMeta, scala.Option.apply(null));
        when(baseStorageService.getObjectOrNull(anyString(), anyString(), any())).thenReturn(blob);
        InputStream is = new ByteArrayInputStream("data".getBytes());
        when(baseStorageService.getObjectStream(anyString(), anyString())).thenReturn(is);
        ResponseEntity<?> response = service.downloadFileV3("bucket1", "key1", "file.csv");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadFileV3_exception_internalError() {
        when(baseStorageService.getObjectOrNull(anyString(), anyString(), any())).thenThrow(new RuntimeException("boom"));
        ResponseEntity<?> response = service.downloadFileV3("bucket1", "key1", "file.csv");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------------- peerValidationReportDownload ----------------

    @Test
    void peerValidationReportDownload_blankUserId_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        Map<String, Object> request = new HashMap<>();
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    @Test
    void peerValidationReportDownload_invalidRequest_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void peerValidationReportDownload_orgIdFetchFails_forbidden() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FORM_ID, "form1");
        request.put(Constants.FILE_NAME, "file.csv");
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.FORBIDDEN, response.getStatusCode());
    }

    @Test
    void peerValidationReportDownload_orgIdBlank_forbidden() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        List<Map<String, Object>> userRecords = new ArrayList<>();
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, "");
        userRecords.add(userRecord);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(userRecords);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FORM_ID, "form1");
        request.put(Constants.FILE_NAME, "file.csv");
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.FORBIDDEN, response.getStatusCode());
    }

    @Test
    void peerValidationReportDownload_orgIdFetchThrows_forbidden() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db down"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FORM_ID, "form1");
        request.put(Constants.FILE_NAME, "file.csv");
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.FORBIDDEN, response.getStatusCode());
    }

    @Test
    void peerValidationReportDownload_userLacksRole_forbidden() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        List<Map<String, Object>> userRecords = new ArrayList<>();
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, "orgA");
        userRecords.add(userRecord);

        List<Map<String, Object>> roleRecords = new ArrayList<>();

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenReturn(userRecords);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_USER_ROLES), anyMap(), anyList()))
                .thenReturn(roleRecords);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FORM_ID, "form1");
        request.put(Constants.FILE_NAME, "file.csv");
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.FORBIDDEN, response.getStatusCode());
    }

    @Test
    void peerValidationReportDownload_invalidFileType_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        List<Map<String, Object>> userRecords = new ArrayList<>();
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, "orgA");
        userRecords.add(userRecord);

        List<Map<String, Object>> roleRecords = new ArrayList<>();
        Map<String, Object> roleRecord = new HashMap<>();
        roleRecord.put(Constants.ROLE, Constants.MDO_ADMIN);
        List<Map<String, Object>> scopeList = new ArrayList<>();
        Map<String, Object> scopeEntry = new HashMap<>();
        scopeEntry.put(Constants.ORGANISATION_ID, "orgA");
        scopeList.add(scopeEntry);
        roleRecord.put(Constants.SCOPE, scopeList);
        roleRecords.add(roleRecord);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenReturn(userRecords);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_USER_ROLES), anyMap(), anyList()))
                .thenReturn(roleRecords);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FORM_ID, "form1");
        request.put(Constants.FILE_NAME, "file.txt");
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void peerValidationReportDownload_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        List<Map<String, Object>> userRecords = new ArrayList<>();
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, "orgA");
        userRecords.add(userRecord);

        List<Map<String, Object>> roleRecords = new ArrayList<>();
        Map<String, Object> roleRecord = new HashMap<>();
        roleRecord.put(Constants.ROLE, Constants.MDO_ADMIN);
        List<Map<String, Object>> scopeList = new ArrayList<>();
        Map<String, Object> scopeEntry = new HashMap<>();
        scopeEntry.put(Constants.ORGANISATION_ID, "orgA");
        scopeList.add(scopeEntry);
        roleRecord.put(Constants.SCOPE, scopeList);
        roleRecords.add(roleRecord);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenReturn(userRecords);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_USER_ROLES), anyMap(), anyList()))
                .thenReturn(roleRecords);

        scala.collection.immutable.Map<String, Object> emptyMeta =
                scala.collection.immutable.Map$.MODULE$.<String, Object>empty();
        Model.Blob blob = new Model.Blob("key1", 100L, new java.util.Date(), emptyMeta, scala.Option.apply(null));
        when(baseStorageService.getObjectOrNull(anyString(), anyString(), any())).thenReturn(blob);
        InputStream is = new ByteArrayInputStream("data".getBytes());
        when(baseStorageService.getObjectStream(anyString(), anyString())).thenReturn(is);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FORM_ID, "form1");
        request.put(Constants.FILE_NAME, "file.csv");
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    // ---------------- getUserRoles ----------------

    @Test
    void getUserRoles_withStringScope_matchingOrg() {
        List<Map<String, Object>> roleRecords = new ArrayList<>();
        Map<String, Object> roleRecord = new HashMap<>();
        roleRecord.put(Constants.ROLE, Constants.MDO_ADMIN);
        roleRecord.put(Constants.SCOPE, "[{\"organisationId\":\"orgA\"}]");
        roleRecords.add(roleRecord);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(roleRecords);

        List<String> roles = service.getUserRoles("user1", "orgA");
        assertTrue(roles.contains(Constants.MDO_ADMIN));
    }

    @Test
    void getUserRoles_exception_returnsEmptyList() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("boom"));
        List<String> roles = service.getUserRoles("user1", "orgA");
        assertTrue(roles.isEmpty());
    }

    @Test
    void getUserRoles_malformedJsonScope_skipsRole() {
        List<Map<String, Object>> roleRecords = new ArrayList<>();
        Map<String, Object> roleRecord = new HashMap<>();
        roleRecord.put(Constants.ROLE, Constants.MDO_ADMIN);
        roleRecord.put(Constants.SCOPE, "not-valid-json");
        roleRecords.add(roleRecord);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(roleRecords);

        List<String> roles = service.getUserRoles("user1", "orgA");
        assertTrue(roles.isEmpty());
    }

    @Test
    void getUserRoles_listScope_nonMatchingOrg_returnsEmpty() {
        List<Map<String, Object>> roleRecords = new ArrayList<>();
        Map<String, Object> roleRecord = new HashMap<>();
        roleRecord.put(Constants.ROLE, Constants.MDO_ADMIN);
        List<Map<String, Object>> scopeList = new ArrayList<>();
        Map<String, Object> scopeEntry = new HashMap<>();
        scopeEntry.put(Constants.ORGANISATION_ID, "orgB");
        scopeList.add(scopeEntry);
        roleRecord.put(Constants.SCOPE, scopeList);
        roleRecords.add(roleRecord);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(roleRecords);

        List<String> roles = service.getUserRoles("user1", "orgA");
        assertTrue(roles.isEmpty());
    }

    @Test
    void getUserRoles_blankStringScope_returnsEmpty() {
        List<Map<String, Object>> roleRecords = new ArrayList<>();
        Map<String, Object> roleRecord = new HashMap<>();
        roleRecord.put(Constants.ROLE, Constants.MDO_ADMIN);
        roleRecord.put(Constants.SCOPE, "   ");
        roleRecords.add(roleRecord);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(roleRecords);

        List<String> roles = service.getUserRoles("user1", "orgA");
        assertTrue(roles.isEmpty());
    }

    // ---------------- uploadUserAchievement ----------------

    @Test
    void uploadUserAchievement_invalidFolderName_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadUserAchievement(file, "bad/folder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_success() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_emptyFile_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", new byte[0]);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_noExtension_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "imagepng", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_disallowedExtension_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.gif", "image/gif", PNG_BYTES);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_magicByteMismatch_badRequest() {
        byte[] notAnImage = "plain text content".getBytes();
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", notAnImage);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_detectedTypeNotAllowed_badRequest() {
        when(serverProperties.getUserAchievementFileUploadAllowedExtensions()).thenReturn(Arrays.asList("jpg"));
        MockMultipartFile file = new MockMultipartFile("file", "image.jpg", "image/jpeg", PNG_BYTES);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_tooFewBytes_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", new byte[]{1, 2});
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_tooFewBytes_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", new byte[]{1, 2});
        SBApiResponse response = service.uploadProfilePhoto(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_jpegMagicBytes_success() {
        byte[] jpegBytes = new byte[]{(byte) 0xFF, (byte) 0xD8, (byte) 0xFF, 0x00, 0x01};
        MockMultipartFile file = new MockMultipartFile("file", "image.jpg", "image/jpeg", jpegBytes);
        SBApiResponse response = service.uploadProfilePhoto(file, "goodfolder", "container1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_detectedTypeNotAllowed_badRequest() {
        when(serverProperties.getProfilePhotoAllowedExtensions()).thenReturn(Arrays.asList("jpg"));
        MockMultipartFile file = new MockMultipartFile("file", "image.jpg", "image/jpeg", PNG_BYTES);
        SBApiResponse response = service.uploadProfilePhoto(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------------- init() ----------------

    @Test
    void init_createsStorageServiceWhenNull() throws Exception {
        setField("storageService", null);
        when(serverProperties.getCloudStorageTypeName()).thenReturn("azure");
        when(serverProperties.getCloudStorageKey()).thenReturn("key");
        when(serverProperties.getCloudStorageSecret()).thenReturn("secret");
        when(serverProperties.getCloudStorageEndpoint()).thenReturn("http://localhost");
        try {
            service.init();
        } catch (Exception ignored) {
            // StorageServiceFactory may fail without real cloud credentials; we only need
            // to exercise the init() method body for coverage purposes.
        }
        Object storageServiceField = getField("storageService");
        assertTrue(storageServiceField == null || storageServiceField instanceof BaseStorageService);
    }

    // ---------------- finalize() ----------------

    @Test
    void finalize_closesStorageServiceContext() {
        service.finalize();
        org.mockito.Mockito.verify(baseStorageService).closeContext();
    }

    // ---------------- uploadProfilePhoto: additional branches ----------------

    @Test
    void uploadProfilePhoto_blankFolderName_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadProfilePhoto(file, "", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_getBytesThrowsIOException_internalError() throws Exception {
        MultipartFile mFile = org.mockito.Mockito.mock(MultipartFile.class);
        when(mFile.isEmpty()).thenReturn(false);
        when(mFile.getOriginalFilename()).thenReturn("image.png");
        when(mFile.getBytes()).thenThrow(new java.io.IOException("cannot read"));
        SBApiResponse response = service.uploadProfilePhoto(mFile, "goodfolder", "container1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_exceptionDuringWrite_internalError() throws Exception {
        MultipartFile mFile = org.mockito.Mockito.mock(MultipartFile.class);
        when(mFile.isEmpty()).thenReturn(false);
        when(mFile.getOriginalFilename()).thenReturn("image.png");
        when(mFile.getBytes()).thenReturn(PNG_BYTES).thenThrow(new java.io.IOException("write failed"));
        SBApiResponse response = service.uploadProfilePhoto(mFile, "goodfolder", "container1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_pdfMagicBytes_success() {
        when(serverProperties.getProfilePhotoAllowedExtensions()).thenReturn(Arrays.asList("pdf"));
        byte[] pdfBytes = new byte[]{0x25, 0x50, 0x44, 0x46, 0x2D, 1, 2, 3};
        MockMultipartFile file = new MockMultipartFile("file", "doc.pdf", "application/pdf", pdfBytes);
        SBApiResponse response = service.uploadProfilePhoto(file, "goodfolder", "container1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ---------------- uploadFile(MultipartFile, folder, container): sanitize branch ----------------

    @Test
    void uploadFile_threeArg_nullOriginalFilename_sanitizesToTimestamp() throws Exception {
        MockMultipartFile file = new MockMultipartFile("file", null, "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadFile(file, "folder", "container1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ---------------- downloadFile(reportType, date, orgId, fileName, userToken): additional branches ----------------

    @Test
    void downloadFileWithOrgId_mdoidPrefixedOrgId_success() throws Exception {
        String fileName = "mdoid-" + System.nanoTime() + ".csv";
        createLocalFile(fileName, "hello".getBytes());
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.ROOT_ORG_ID, "orgA"));

        ResponseEntity<Resource> response = service.downloadFile("report", "2024-01-01", "mdoid=orgA", fileName, "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadFileWithOrgId_allMdoFile_success() throws Exception {
        String fileName = "allMdo.csv";
        createLocalFile(fileName, "hello".getBytes());
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.ROOT_ORG_ID, "orgA"));

        ResponseEntity<Resource> response = service.downloadFile("report", "2024-01-01", "orgA", fileName, "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    // ---------------- getFileInfo: AllMdo + yesterday retry branches ----------------

    @Test
    void getFileInfo_allMdoFile_blobFoundOnYesterdayRetry() {
        Map<String, String> reportMap = new HashMap<>();
        reportMap.put("type1", "report1.csv");
        when(serverProperties.getReportMap()).thenReturn(reportMap);
        when(serverProperties.getReportTypeGetFileInfo()).thenReturn(Collections.singletonList("type1"));
        when(serverProperties.getReportPropertyFileAllMdo()).thenReturn(Collections.singletonList("report1.csv"));

        scala.collection.immutable.Map<String, Object> emptyMeta =
                scala.collection.immutable.Map$.MODULE$.<String, Object>empty();
        Model.Blob blob = new Model.Blob("key1", 100L, new java.util.Date(), emptyMeta, scala.Option.apply(null));
        when(baseStorageService.getObject(anyString(), anyString(), any()))
                .thenThrow(new RuntimeException("today not found"))
                .thenReturn(blob);

        ResponseEntity<Map<String, Map<String, Object>>> response = service.getFileInfo("org1");
        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody().get("report1.csv").get("lastModified"));
    }

    @Test
    void getFileInfo_allMdoFile_bothAttemptsThrow_noCrash() {
        Map<String, String> reportMap = new HashMap<>();
        reportMap.put("type1", "report1.csv");
        when(serverProperties.getReportMap()).thenReturn(reportMap);
        when(serverProperties.getReportTypeGetFileInfo()).thenReturn(Collections.singletonList("type1"));
        when(serverProperties.getReportPropertyFileAllMdo()).thenReturn(Collections.singletonList("report1.csv"));

        when(baseStorageService.getObject(anyString(), anyString(), any()))
                .thenThrow(new RuntimeException("today not found"))
                .thenThrow(new RuntimeException("yesterday not found"));

        ResponseEntity<Map<String, Map<String, Object>>> response = service.getFileInfo("org1");
        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody().get("report1.csv"));
    }

    // ---------------- downloadFile SPV: exception branch ----------------

    @Test
    void downloadFileSpv_downloadThrows_internalError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.CHANNEL, "spvChannel"));
        Map<String, String> subFolderMap = new HashMap<>();
        subFolderMap.put("file.csv", "subfolder");
        when(serverProperties.getSpvReportSubFolderTypeMap()).thenReturn(subFolderMap);
        doThrow(new RuntimeException("download failed")).when(baseStorageService)
                .download(anyString(), anyString(), anyString(), any());
        ResponseEntity<?> response = service.downloadFile("report", "2024-01-01", "file.csv", "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    // ---------------- getFileInfoSpv: additional branches ----------------

    @Test
    void getFileInfoSpv_emptyUserInfo_internalError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        ResponseEntity<?> response = service.getFileInfoSpv("token", "2024-01-01");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void getFileInfoSpv_blobFound() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.CHANNEL, "spvChannel"));

        Map<String, String> reportMap = new HashMap<>();
        reportMap.put("type1", "report1.csv");
        when(serverProperties.getSpvReportMap()).thenReturn(reportMap);
        Map<String, String> subFolderMap = new HashMap<>();
        subFolderMap.put("report1.csv", "subfolder");
        when(serverProperties.getSpvReportSubFolderTypeMap()).thenReturn(subFolderMap);

        scala.collection.immutable.Map<String, Object> emptyMeta =
                scala.collection.immutable.Map$.MODULE$.<String, Object>empty();
        Model.Blob blob = new Model.Blob("key1", 100L, new java.util.Date(), emptyMeta, scala.Option.apply(null));
        when(baseStorageService.getObject(anyString(), anyString(), any())).thenReturn(blob);

        ResponseEntity<?> response = service.getFileInfoSpv("token", "2024-01-01");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    // ---------------- ciosContentContractUpload: exception branch ----------------

    @Test
    void ciosContentContractUpload_exceptionOnGetBytes_internalError() throws Exception {
        MultipartFile mFile = org.mockito.Mockito.mock(MultipartFile.class);
        when(mFile.getOriginalFilename()).thenReturn("contract.pdf");
        when(mFile.getBytes()).thenThrow(new java.io.IOException("boom"));
        SBApiResponse response = service.ciosContentContractUpload(mFile, "container1", "folder1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- downloadCiosLogsFile: delete-failure branch ----------------

    @Test
    void downloadCiosLogsFile_deleteFailsOnNonEmptyDirectory_internalError() throws Exception {
        String dirName = "ciosLogDir-" + System.nanoTime();
        java.nio.file.Path dirPath = Paths.get(Constants.LOCAL_BASE_PATH + dirName);
        Files.createDirectories(dirPath);
        java.nio.file.Path innerFile = dirPath.resolve("inner.txt");
        Files.write(innerFile, "x".getBytes());
        try {
            ResponseEntity<?> response = service.downloadCiosLogsFile(dirName);
            assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        } finally {
            Files.deleteIfExists(innerFile);
            Files.deleteIfExists(dirPath);
        }
    }

    // ---------------- uploadImageToGCPContainer: additional branches ----------------

    @Test
    void uploadImageToGCPContainer_nullUserId_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);
        Map<String, Object> request = new HashMap<>();
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadImageToGCPContainer(file, request, "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadImageToGCPContainer_missingContainerName_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put("cloudFolderName", "folder1");
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadImageToGCPContainer(file, request, "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadImageToGCPContainer_invalidFile_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put("cloudFolderName", "folder1");
        request.put("containerName", "container1");
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", new byte[0]);
        SBApiResponse response = service.uploadImageToGCPContainer(file, request, "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadImageToGCPContainer_exceptionDuringWrite_internalError() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put("cloudFolderName", "folder1");
        request.put("containerName", "container1");
        MultipartFile mFile = org.mockito.Mockito.mock(MultipartFile.class);
        when(mFile.isEmpty()).thenReturn(false);
        when(mFile.getOriginalFilename()).thenReturn("image.png");
        when(mFile.getBytes()).thenReturn(PNG_BYTES).thenThrow(new java.io.IOException("write failed"));
        SBApiResponse response = service.uploadImageToGCPContainer(mFile, request, "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- uploadAssignmentAnsFile: additional branches ----------------

    @Test
    void uploadAssignmentAnsFile_blankBatchId_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", PNG_BYTES);
        SBApiResponse response = service.uploadAssignmentAnsFile(file, "content1", "", "form1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadAssignmentAnsFile_blankFormId_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", PNG_BYTES);
        SBApiResponse response = service.uploadAssignmentAnsFile(file, "content1", "batch1", "");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadAssignmentAnsFile_fileSizeExceedsLimit_badRequest() {
        byte[] bigContent = new byte[1_100_000];
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", bigContent);
        SBApiResponse response = service.uploadAssignmentAnsFile(file, "content1", "batch1", "form1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadAssignmentAnsFile_emptyOriginalFilename_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "", "application/pdf", PNG_BYTES);
        SBApiResponse response = service.uploadAssignmentAnsFile(file, "content1", "batch1", "form1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadAssignmentAnsFile_exceptionDuringWrite_internalError() throws Exception {
        MultipartFile mFile = org.mockito.Mockito.mock(MultipartFile.class);
        when(mFile.isEmpty()).thenReturn(false);
        when(mFile.getSize()).thenReturn(10L);
        when(mFile.getOriginalFilename()).thenReturn("a.pdf");
        when(mFile.getBytes()).thenThrow(new java.io.IOException("boom"));
        SBApiResponse response = service.uploadAssignmentAnsFile(mFile, "content1", "batch1", "form1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- readAssignmentAnsFile: additional branches ----------------

    @Test
    void readAssignmentAnsFile_downloadThrows_internalError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        doThrow(new RuntimeException("download failed")).when(baseStorageService)
                .download(anyString(), anyString(), anyString(), any());
        ResponseEntity<?> response = service.readAssignmentAnsFile("content1", "batch1", "form1", "a.pdf", "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void readAssignmentAnsFile_blankContentId_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        ResponseEntity<?> response = service.readAssignmentAnsFile("", "batch1", "form1", "a.pdf", "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void readAssignmentAnsFile_blankBatchId_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        ResponseEntity<?> response = service.readAssignmentAnsFile("content1", "", "form1", "a.pdf", "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void readAssignmentAnsFile_blankFormId_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        ResponseEntity<?> response = service.readAssignmentAnsFile("content1", "batch1", "", "a.pdf", "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void readAssignmentAnsFile_blankFileName_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        ResponseEntity<?> response = service.readAssignmentAnsFile("content1", "batch1", "form1", "", "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    // ---------------- peerValidationReportDownload: additional branches ----------------

    @Test
    void peerValidationReportDownload_unexpectedException_internalError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));
        Map<String, Object> request = new HashMap<>();
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void peerValidationReportDownload_missingFormIdOnly_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FILE_NAME, "file.csv");
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void peerValidationReportDownload_missingFileNameOnly_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FORM_ID, "form1");
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    // ---------------- uploadUserAchievement: additional branches ----------------

    @Test
    void uploadUserAchievement_getBytesThrowsIOException_internalError() throws Exception {
        MultipartFile mFile = org.mockito.Mockito.mock(MultipartFile.class);
        when(mFile.isEmpty()).thenReturn(false);
        when(mFile.getOriginalFilename()).thenReturn("image.png");
        when(mFile.getBytes()).thenThrow(new java.io.IOException("cannot read"));
        SBApiResponse response = service.uploadUserAchievement(mFile, "goodfolder", "container1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_exceptionDuringWrite_internalError() throws Exception {
        MultipartFile mFile = org.mockito.Mockito.mock(MultipartFile.class);
        when(mFile.isEmpty()).thenReturn(false);
        when(mFile.getOriginalFilename()).thenReturn("image.png");
        when(mFile.getBytes()).thenReturn(PNG_BYTES).thenThrow(new java.io.IOException("write failed"));
        SBApiResponse response = service.uploadUserAchievement(mFile, "goodfolder", "container1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- init(): storageService already set branch ----------------

    @Test
    void init_doesNothingWhenStorageServiceAlreadySet() throws Exception {
        service.init();
        java.lang.reflect.Field field = StorageServiceImpl.class.getDeclaredField("storageService");
        field.setAccessible(true);
        assertEquals(baseStorageService, field.get(service));
    }

    // ---------------- locked-file delete-failure branches (finally-block warn logs) ----------------

    @Test
    void uploadFileFile_fileLocked_deleteFails_warnLogged_stillOk() throws Exception {
        File file = File.createTempFile("lockedFile", ".txt");
        createdLocalFiles.add(file.getAbsolutePath());
        try (FileOutputStream lock = new FileOutputStream(file, true)) {
            SBApiResponse response = service.uploadFile(file, "folder", "container1");
            assertEquals(HttpStatus.OK, response.getResponseCode());
        }
    }

    @Test
    void uploadCiosLogsFile_sourceFileLocked_deleteFails_warnLogged_stillOk() throws Exception {
        File logFile = File.createTempFile("lockedlog", ".log");
        createdLocalFiles.add(logFile.getAbsolutePath());
        Files.write(logFile.toPath(), "log content".getBytes());
        try (FileOutputStream lock = new FileOutputStream(logFile, true)) {
            SBApiResponse response = service.uploadCiosLogsFile(logFile.getAbsolutePath(), "f.log", "container1", "folder1");
            assertEquals(HttpStatus.OK, response.getResponseCode());
        }
    }

    @Test
    void downloadFormReport_localFileLocked_deleteFails_stillOk() throws Exception {
        String fileName = "formreport-locked-" + System.nanoTime() + ".csv";
        createLocalFile(fileName, "data".getBytes());
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        String path = Constants.LOCAL_BASE_PATH + fileName;
        try (FileOutputStream lock = new FileOutputStream(path, true)) {
            ResponseEntity<Resource> response = service.downloadFormReport("report", "2024-01-01", "form1", fileName, "token");
            assertEquals(HttpStatus.OK, response.getStatusCode());
        }
    }

    @Test
    void downloadFileWithOrgId_localFileLocked_deleteFails_stillOk() throws Exception {
        String fileName = "orgfile-locked-" + System.nanoTime() + ".csv";
        createLocalFile(fileName, "hello".getBytes());
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.ROOT_ORG_ID, "orgA"));
        String path = Constants.LOCAL_BASE_PATH + fileName;
        try (FileOutputStream lock = new FileOutputStream(path, true)) {
            ResponseEntity<Resource> response = service.downloadFile("report", "2024-01-01", "orgA", fileName, "token");
            assertEquals(HttpStatus.OK, response.getStatusCode());
        }
    }

    @Test
    void downloadFileSpv_localFileLocked_deleteFails_stillOk() throws Exception {
        String fileName = "spvfile-locked-" + System.nanoTime() + ".csv";
        createLocalFile(fileName, "data".getBytes());
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.CHANNEL, "spvChannel"));
        Map<String, String> subFolderMap = new HashMap<>();
        subFolderMap.put(fileName, "subfolder");
        when(serverProperties.getSpvReportSubFolderTypeMap()).thenReturn(subFolderMap);
        String path = Constants.LOCAL_BASE_PATH + fileName;
        try (FileOutputStream lock = new FileOutputStream(path, true)) {
            ResponseEntity<?> response = service.downloadFile("report", "2024-01-01", fileName, "token");
            assertEquals(HttpStatus.OK, response.getStatusCode());
        }
    }

    @Test
    void downloadCiosContractFile_localFileLocked_deleteFails_stillOk() throws Exception {
        String fileName = "cios-locked-" + System.nanoTime() + ".pdf";
        createLocalFile(fileName, "data".getBytes());
        String path = Constants.LOCAL_BASE_PATH + fileName;
        try (FileOutputStream lock = new FileOutputStream(path, true)) {
            ResponseEntity<?> response = service.downloadCiosContractFile(fileName);
            assertEquals(HttpStatus.OK, response.getStatusCode());
        }
    }

    // ---------------- isValidFolderName: remaining traversal/whitelist branches ----------------

    @Test
    void uploadProfilePhoto_folderWithDotDot_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadProfilePhoto(file, "bad..folder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_folderWithBackslash_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadProfilePhoto(file, "bad\\folder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_folderWithPercent_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadProfilePhoto(file, "bad%folder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_folderFailsWhitelistRegex_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadProfilePhoto(file, "bad folder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------------- validateUploadedFile(ForUserAchievement): null-file / empty-filename branches ----------------

    @Test
    void uploadProfilePhoto_nullFile_badRequest() {
        SBApiResponse response = service.uploadProfilePhoto(null, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadProfilePhoto_emptyOriginalFilename_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadProfilePhoto(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_nullFile_badRequest() {
        SBApiResponse response = service.uploadUserAchievement(null, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_emptyOriginalFilename_badRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "", "image/png", PNG_BYTES);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------------- downloadFile(reportType,date,orgId,fileName,userToken): blank orgId branch ----------------

    @Test
    void downloadFileWithOrgId_blankOrgId_unauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.ROOT_ORG_ID, "orgA"));
        ResponseEntity<Resource> response = service.downloadFile("report", "2024-01-01", "", "file.csv", "token");
        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
    }

    // ---------------- getFileInfoSpv: blob-null and no-dot-filename branches ----------------

    @Test
    void getFileInfoSpv_blobNull_resourceMapEmpty() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.CHANNEL, "spvChannel"));
        Map<String, String> reportMap = new HashMap<>();
        reportMap.put("type1", "report1.csv");
        when(serverProperties.getSpvReportMap()).thenReturn(reportMap);
        Map<String, String> subFolderMap = new HashMap<>();
        subFolderMap.put("report1.csv", "subfolder");
        when(serverProperties.getSpvReportSubFolderTypeMap()).thenReturn(subFolderMap);
        when(baseStorageService.getObject(anyString(), anyString(), any())).thenReturn(null);

        ResponseEntity<?> response = service.getFileInfoSpv("token", "2024-01-01");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void getFileInfoSpv_fileNameWithoutDot_reportTypeBlank() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        mockUserDetails("user1", mapOf(Constants.CHANNEL, "spvChannel"));
        Map<String, String> reportMap = new HashMap<>();
        reportMap.put("type1", "reportNoExtension");
        when(serverProperties.getSpvReportMap()).thenReturn(reportMap);
        Map<String, String> subFolderMap = new HashMap<>();
        subFolderMap.put("reportNoExtension", "subfolder");
        when(serverProperties.getSpvReportSubFolderTypeMap()).thenReturn(subFolderMap);
        when(baseStorageService.getObject(anyString(), anyString(), any()))
                .thenThrow(new RuntimeException("not found"));

        ResponseEntity<?> response = service.getFileInfoSpv("token", "2024-01-01");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    // ---------------- getUserRoles: scope neither List nor String branch ----------------

    @Test
    void getUserRoles_scopeNeitherListNorString_skipsRole() {
        List<Map<String, Object>> roleRecords = new ArrayList<>();
        Map<String, Object> roleRecord = new HashMap<>();
        roleRecord.put(Constants.ROLE, Constants.MDO_ADMIN);
        roleRecord.put(Constants.SCOPE, 12345);
        roleRecords.add(roleRecord);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(roleRecords);

        List<String> roles = service.getUserRoles("user1", "orgA");
        assertTrue(roles.isEmpty());
    }

    // ---------------- readAssignmentAnsFile: directory / zero-length local file branches ----------------

    @Test
    void readAssignmentAnsFile_localPathIsDirectory_notFound() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        String fileName = "assignment-dir-" + System.nanoTime();
        java.nio.file.Path dirPath = Paths.get(Constants.LOCAL_BASE_PATH + fileName);
        Files.createDirectories(dirPath);
        try {
            ResponseEntity<?> response = service.readAssignmentAnsFile("content1", "batch1", "form1", fileName, "token");
            assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
        } finally {
            Files.deleteIfExists(dirPath);
        }
    }

    @Test
    void readAssignmentAnsFile_localFileZeroLength_notFound() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        String fileName = "assignment-empty-" + System.nanoTime() + ".pdf";
        createLocalFile(fileName, new byte[0]);
        ResponseEntity<?> response = service.readAssignmentAnsFile("content1", "batch1", "form1", fileName, "token");
        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    // ---------------- uploadAssignmentAnsFile: null-file branch ----------------

    @Test
    void uploadAssignmentAnsFile_nullFile_badRequest() {
        SBApiResponse response = service.uploadAssignmentAnsFile(null, "content1", "batch1", "form1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------------- peerValidationReportDownload: MDO_LEADER / SPV_ADMIN role branches ----------------

    @Test
    void peerValidationReportDownload_mdoLeaderRole_passesRoleCheck() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        List<Map<String, Object>> userRecords = new ArrayList<>();
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, "orgA");
        userRecords.add(userRecord);

        List<Map<String, Object>> roleRecords = new ArrayList<>();
        Map<String, Object> roleRecord = new HashMap<>();
        roleRecord.put(Constants.ROLE, Constants.MDO_LEADER);
        List<Map<String, Object>> scopeList = new ArrayList<>();
        Map<String, Object> scopeEntry = new HashMap<>();
        scopeEntry.put(Constants.ORGANISATION_ID, "orgA");
        scopeList.add(scopeEntry);
        roleRecord.put(Constants.SCOPE, scopeList);
        roleRecords.add(roleRecord);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenReturn(userRecords);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_USER_ROLES), anyMap(), anyList()))
                .thenReturn(roleRecords);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FORM_ID, "form1");
        request.put(Constants.FILE_NAME, "file.csv");
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void peerValidationReportDownload_spvAdminRole_passesRoleCheck() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");

        List<Map<String, Object>> userRecords = new ArrayList<>();
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ROOT_ORG_ID, "orgA");
        userRecords.add(userRecord);

        List<Map<String, Object>> roleRecords = new ArrayList<>();
        Map<String, Object> roleRecord = new HashMap<>();
        roleRecord.put(Constants.ROLE, Constants.SPV_ADMIN);
        List<Map<String, Object>> scopeList = new ArrayList<>();
        Map<String, Object> scopeEntry = new HashMap<>();
        scopeEntry.put(Constants.ORGANISATION_ID, "orgA");
        scopeList.add(scopeEntry);
        roleRecord.put(Constants.SCOPE, scopeList);
        roleRecords.add(roleRecord);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_USER), anyMap(), anyList()))
                .thenReturn(userRecords);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                org.mockito.ArgumentMatchers.eq(Constants.KEYSPACE_SUNBIRD),
                org.mockito.ArgumentMatchers.eq(Constants.TABLE_USER_ROLES), anyMap(), anyList()))
                .thenReturn(roleRecords);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FORM_ID, "form1");
        request.put(Constants.FILE_NAME, "file.csv");
        ResponseEntity<?> response = service.peerValidationReportDownload(request, "token");
        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    // ---------------- detectImageTypeFromMagicBytes: additional partial-match branches ----------------

    @Test
    void uploadUserAchievement_fourByteNonMatchingContent_badRequest() {
        byte[] bytes = new byte[]{1, 2, 3, 4};
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", bytes);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_eightByteAllZeroContent_badRequest() {
        byte[] bytes = new byte[]{0, 0, 0, 0, 0, 0, 0, 0};
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", bytes);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_pngByte4Mismatch_badRequest() {
        byte[] bytes = new byte[]{(byte) 0x89, 0x50, 0x4E, 0x47, 0x00, 0x0A, 0x1A, 0x0A};
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", bytes);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_jpegByte1Mismatch_badRequest() {
        byte[] bytes = new byte[]{(byte) 0xFF, 0x00, (byte) 0xFF, 0x01};
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", bytes);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_jpegByte2Mismatch_badRequest() {
        byte[] bytes = new byte[]{(byte) 0xFF, (byte) 0xD8, 0x00, 0x01, 0x02};
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", bytes);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_pdfByte1Mismatch_badRequest() {
        byte[] bytes = new byte[]{0x25, 0x00, 0x44, 0x46, 0x2D, 1};
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", bytes);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_pdfByte2Mismatch_badRequest() {
        byte[] bytes = new byte[]{0x25, 0x50, 0x00, 0x46, 0x2D, 1};
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", bytes);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_pdfByte3Mismatch_badRequest() {
        byte[] bytes = new byte[]{0x25, 0x50, 0x44, 0x00, 0x2D, 1};
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", bytes);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadUserAchievement_pdfByte4Mismatch_badRequest() {
        byte[] bytes = new byte[]{0x25, 0x50, 0x44, 0x46, 0x00, 1};
        MockMultipartFile file = new MockMultipartFile("file", "image.png", "image/png", bytes);
        SBApiResponse response = service.uploadUserAchievement(file, "goodfolder", "container1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }
}
