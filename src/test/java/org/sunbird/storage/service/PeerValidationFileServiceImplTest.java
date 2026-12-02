package org.sunbird.storage.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.ProjectUtil;
import org.sunbird.common.util.Constants;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class PeerValidationFileServiceImplTest {

    @Mock private CbExtServerProperties serverProperties;
    @Mock private StorageService storageServiceImpl;
    @Mock private AccessTokenValidator accessTokenValidator;

    private PeerValidationFileServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new PeerValidationFileServiceImpl();
        setField("serverProperties", serverProperties);
        setField("storageServiceImpl", storageServiceImpl);
        setField("accessTokenValidator", accessTokenValidator);

        when(serverProperties.getPeerValidationSubmissionFolder()).thenReturn("peerSubmissions");
        when(serverProperties.getCloudPublicContainerName()).thenReturn("publicContainer");
        when(serverProperties.getPeerValidationPdfMaxSize()).thenReturn(5000L);
        when(serverProperties.getPeerValidationVideoMaxSize()).thenReturn(50000L);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = PeerValidationFileServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    @Test
    void uploadPeerValidationFile_blankUserId_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", "data".getBytes());
        SBApiResponse response = service.uploadPeerValidationFile(file, "form1", "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadPeerValidationFile_emptyFile_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", new byte[0]);
        SBApiResponse response = service.uploadPeerValidationFile(file, "form1", "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadPeerValidationFile_nullContentType_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", null, "data".getBytes());
        SBApiResponse response = service.uploadPeerValidationFile(file, "form1", "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadPeerValidationFile_pdfTooLarge_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        byte[] bigContent = new byte[6000];
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", bigContent);
        SBApiResponse response = service.uploadPeerValidationFile(file, "form1", "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadPeerValidationFile_disallowedContentType_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        MockMultipartFile file = new MockMultipartFile("file", "a.txt", "text/plain", "data".getBytes());
        SBApiResponse response = service.uploadPeerValidationFile(file, "form1", "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void uploadPeerValidationFile_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", "data".getBytes());

        SBApiResponse uploadResult = ProjectUtil.createDefaultResponse(Constants.API_FILE_UPLOAD);
        when(storageServiceImpl.uploadFile(any(java.io.File.class), anyString(), anyString())).thenReturn(uploadResult);

        SBApiResponse response = service.uploadPeerValidationFile(file, "form1", "token");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void uploadPeerValidationFile_videoSuccess() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        MockMultipartFile file = new MockMultipartFile("file", "a.mp4", "video/mp4", "data".getBytes());

        SBApiResponse uploadResult = ProjectUtil.createDefaultResponse(Constants.API_FILE_UPLOAD);
        when(storageServiceImpl.uploadFile(any(java.io.File.class), anyString(), anyString())).thenReturn(uploadResult);

        SBApiResponse response = service.uploadPeerValidationFile(file, "form1", "token");
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void uploadPeerValidationFile_exception_internalError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", "data".getBytes());
        SBApiResponse response = service.uploadPeerValidationFile(file, "form1", "token");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void uploadPeerValidationFile_videoTooLarge_badRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        byte[] bigContent = new byte[60000];
        MockMultipartFile file = new MockMultipartFile("file", "a.mp4", "video/mp4", bigContent);
        SBApiResponse response = service.uploadPeerValidationFile(file, "form1", "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void init_whenStorageServiceAlreadySet_doesNotReinitialize() throws Exception {
        org.sunbird.cloud.storage.BaseStorageService existing =
                org.mockito.Mockito.mock(org.sunbird.cloud.storage.BaseStorageService.class);
        setField("storageService", existing);
        service.init();

        java.lang.reflect.Field field = PeerValidationFileServiceImpl.class.getDeclaredField("storageService");
        field.setAccessible(true);
        assertSame(existing, field.get(service));
    }
}
