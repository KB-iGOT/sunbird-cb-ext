package org.sunbird.migrate;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.migrate.service.UserMigrationService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class UserMigrationControllerTest {

    @Mock private UserMigrationService userMigrationService;

    private UserMigrationController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.initMocks(this);
        controller = new UserMigrationController();
        java.lang.reflect.Field field = UserMigrationController.class.getDeclaredField("userMigrationService");
        field.setAccessible(true);
        field.set(controller, userMigrationService);
    }

    private SBApiResponse responseWithCode(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    @Test
    void initiateUserMigration_delegatesToService() throws Exception {
        when(userMigrationService.migrateUsers()).thenReturn(responseWithCode(HttpStatus.OK));

        ResponseEntity<?> result = controller.initiateUserMigration();

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void getSampleMappingFileBulkUpload_delegatesToService() throws Exception {
        ResponseEntity<org.springframework.core.io.ByteArrayResource> serviceResponse =
                ResponseEntity.ok(new org.springframework.core.io.ByteArrayResource(new byte[]{1, 2, 3}));
        when(userMigrationService.downloadBulkTransferSampleFile(anyString(), anyString(), anyString()))
                .thenReturn(serviceResponse);

        ResponseEntity<?> result = controller.getSampleMappingFileBulkUpload("root1", "token", "fwk1_org_hierarchy");

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void bulkUploadOrgHierarchyMapping_delegatesToService() {
        when(userMigrationService.bulkUploadUserTransfer(any(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(responseWithCode(HttpStatus.OK));
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", new byte[]{1});

        ResponseEntity<?> result = controller.bulkUploadOrgHierarchyMapping("root1", file, "fwk1", "token", "org1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void bulkUploadOrgHierarchyMappingV2_delegatesToService() {
        when(userMigrationService.bulkUploadUserTransferV2(any(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(responseWithCode(HttpStatus.OK));
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx", "application/octet-stream", new byte[]{1});

        ResponseEntity<?> result = controller.bulkUploadOrgHierarchyMappingV2("root1", file, "fwk1", "token", "org1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void getBulkUploadDetails_delegatesToService() {
        when(userMigrationService.getBulkUploadDetailsForOrgDesignationMapping(anyString(), anyString(), anyString()))
                .thenReturn(responseWithCode(HttpStatus.OK));

        ResponseEntity<?> result = controller.getBulkUploadDetails("org1", "root1", "token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }

    @Test
    void downloadFile_delegatesToService() {
        ResponseEntity<?> serviceResponse = ResponseEntity.ok(new byte[]{1, 2, 3});
        org.mockito.Mockito.doReturn(serviceResponse)
                .when(userMigrationService).downloadFile(anyString(), anyString(), anyString());

        ResponseEntity<?> result = controller.downloadFile("report.xlsx", "root1", "token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
    }
}
