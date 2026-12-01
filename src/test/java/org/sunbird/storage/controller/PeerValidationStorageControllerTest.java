package org.sunbird.storage.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.ProjectUtil;
import org.sunbird.storage.service.PeerValidationFileService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class PeerValidationStorageControllerTest {

    @Mock private PeerValidationFileService peerValidationFileService;

    private PeerValidationStorageController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new PeerValidationStorageController();
        java.lang.reflect.Field field = PeerValidationStorageController.class.getDeclaredField("peerValidationFileService");
        field.setAccessible(true);
        field.set(controller, peerValidationFileService);
    }

    @Test
    void uploadPeerValidationFile_returnsResponseCode() {
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", "data".getBytes());
        SBApiResponse serviceResponse = ProjectUtil.createDefaultResponse(Constants.API_FILE_UPLOAD);
        when(peerValidationFileService.uploadPeerValidationFile(any(), anyString(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.uploadPeerValidationFile(file, "form1", "token");
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void uploadPeerValidationFile_badRequestPropagated() {
        MockMultipartFile file = new MockMultipartFile("file", "a.pdf", "application/pdf", "data".getBytes());
        SBApiResponse serviceResponse = ProjectUtil.createDefaultResponse(Constants.API_FILE_UPLOAD);
        serviceResponse.setResponseCode(HttpStatus.BAD_REQUEST);
        when(peerValidationFileService.uploadPeerValidationFile(any(), anyString(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.uploadPeerValidationFile(file, "form1", "token");
        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }
}
