package org.sunbird.storage.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.core.io.Resource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.ProjectUtil;
import org.sunbird.storage.service.StorageService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class StorageControllerTest {

    @Mock private StorageService storageService;
    @Mock private CbExtServerProperties serverConfig;

    private StorageController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new StorageController();
        setField("storageService", storageService);
        setField("serverConfig", serverConfig);

        when(serverConfig.getCloudContainerName()).thenReturn("container1");
        when(serverConfig.getCloudProfileImageContainerName()).thenReturn("profileContainer");
        when(serverConfig.getCiosCloudContainerName()).thenReturn("ciosContainer");
        when(serverConfig.getCiosCloudFolderName()).thenReturn("ciosFolder");
        when(serverConfig.getCiosFileLogsCloudFolderName()).thenReturn("ciosLogsFolder");
        when(serverConfig.getCiosCloudIconFolderName()).thenReturn("ciosIconFolder");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = StorageController.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(controller, value);
    }

    private SBApiResponse okResponse() {
        return ProjectUtil.createDefaultResponse(Constants.API_FILE_UPLOAD);
    }

    @Test
    void upload_returnsResponseCode() throws Exception {
        MockMultipartFile file = new MockMultipartFile("file", "a.png", "image/png", "data".getBytes());
        when(storageService.uploadFile(any(MockMultipartFile.class), anyString())).thenReturn(okResponse());

        ResponseEntity<?> response = controller.upload(file);
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void deleteCloudFile_returnsResponseCode() throws Exception {
        when(storageService.deleteFile(anyString(), anyString())).thenReturn(okResponse());
        ResponseEntity<?> response = controller.deleteCloudFile("file.txt");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadFile_delegatesToService() {
        ResponseEntity<Resource> serviceResponse = ResponseEntity.ok().build();
        when(storageService.downloadFile(anyString(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.downloadFile("report", "2024-01-01", "org1", "token", "file.csv");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void getFileInfo_delegatesToService() {
        Map<String, Map<String, Object>> body = new HashMap<>();
        when(storageService.getFileInfo(anyString())).thenReturn(ResponseEntity.ok(body));

        ResponseEntity<?> response = controller.getFileInfo("org1");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void profileUpload_userAchievementFolder_delegatesToUploadUserAchievement() throws Exception {
        MockMultipartFile file = new MockMultipartFile("file", "a.png", "image/png", "data".getBytes());
        when(storageService.uploadUserAchievement(any(), anyString(), anyString())).thenReturn(okResponse());

        ResponseEntity<?> response = controller.profileUpload(Constants.USER_ACHIEVEMENT_CLOUD_FOLDER_NAME, file);
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void profileUpload_otherFolder_delegatesToUploadProfilePhoto() throws Exception {
        MockMultipartFile file = new MockMultipartFile("file", "a.png", "image/png", "data".getBytes());
        when(storageService.uploadProfilePhoto(any(), anyString(), anyString())).thenReturn(okResponse());

        ResponseEntity<?> response = controller.profileUpload("otherFolder", file);
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadFileSPV_delegatesToService() {
        when(storageService.downloadFile(anyString(), anyString(), anyString(), anyString()))
                .thenReturn(ResponseEntity.ok().build());

        ResponseEntity<?> response = controller.downloadFileSPV("report", "2024-01-01", "token", "file.csv");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void getFileInfoSPV_delegatesToService() {
        when(storageService.getFileInfoSpv(anyString(), anyString())).thenReturn(ResponseEntity.ok().build());

        ResponseEntity<?> response = controller.getFileInfoSPV("token", "2024-01-01");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void orgStoreUpload_returnsResponseCode() throws Exception {
        MockMultipartFile file = new MockMultipartFile("file", "a.png", "image/png", "data".getBytes());
        when(storageService.uploadFileForOrg(any(), anyString())).thenReturn(okResponse());

        ResponseEntity<?> response = controller.orgStoreUpload("token", file);
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void ciosContentIconUpload_returnsResponseCode() throws Exception {
        MockMultipartFile file = new MockMultipartFile("file", "a.png", "image/png", "data".getBytes());
        when(storageService.ciosContentIconUpload(any(), anyString(), anyString())).thenReturn(okResponse());

        ResponseEntity<?> response = controller.ciosContentIconUpload(file);
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void ciosContentContractUpload_returnsResponseCode() {
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", "data".getBytes());
        when(storageService.ciosContentContractUpload(any(), anyString(), anyString())).thenReturn(okResponse());

        ResponseEntity<?> response = controller.ciosContentContractUpload(file);
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadCiosContractFile_delegatesToService() {
        when(storageService.downloadCiosContractFile(anyString())).thenReturn(ResponseEntity.ok().build());
        ResponseEntity<?> response = controller.downloadCiosContractFile("file.pdf");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void uploadCiosLogsFile_returnsResponseCode() {
        when(storageService.uploadCiosLogsFile(anyString(), anyString(), anyString(), anyString())).thenReturn(okResponse());
        ResponseEntity<?> response = controller.uploadCiosLogsFile("/tmp/some.log");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadCiosLogsFile_delegatesToService() {
        when(storageService.downloadCiosLogsFile(anyString())).thenReturn(ResponseEntity.ok().build());
        ResponseEntity<?> response = controller.downloadCiosLogsFile("file.log");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void uploadImageToGCPContainer_returnsResponseCode() {
        MockMultipartFile file = new MockMultipartFile("file", "a.png", "image/png", "data".getBytes());
        when(storageService.uploadImageToGCPContainer(any(), anyMap(), anyString())).thenReturn(okResponse());

        ResponseEntity<SBApiResponse> response = controller.uploadImageToGCPContainer(file, new HashMap<>(), "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void uploadAssignmentFile_returnsResponseCode() {
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", "data".getBytes());
        when(storageService.uploadAssignmentAnsFile(any(), anyString(), anyString(), anyString())).thenReturn(okResponse());

        ResponseEntity<SBApiResponse> response = controller.uploadAssignmentFile(file, "content1", "batch1", "form1");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void readAssignmentAnswerFile_delegatesToService() {
        when(storageService.readAssignmentAnsFile(anyString(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(ResponseEntity.ok().build());

        ResponseEntity<?> response = controller.readAssignmentAnswerFile("content1", "batch1", "form1", "file.pdf", "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadFormReport_delegatesToService() {
        when(storageService.downloadFormReport(anyString(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(ResponseEntity.ok().build());

        ResponseEntity<?> response = controller.downloadFormReport("report", "2024-01-01", "form1", "file.csv", "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadFileForMdoAdmin_delegatesToService() {
        when(storageService.peerValidationReportDownload(anyMap(), anyString())).thenReturn(ResponseEntity.ok().build());

        ResponseEntity<?> response = controller.downloadFileForMdoAdmin(new HashMap<>(), "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }
}
