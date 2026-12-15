package org.sunbird.migrate;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.multipart.MultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.migrate.service.UserMigrationService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserMigrationControllerTest {

    private static final String ROOT_ORG_ID = "root-org-1";
    private static final String ACCESS_TOKEN = "test-access-token";
    private static final String L0_ORG_ID = "root-org-1_org_hierarchy";
    private static final String ORG_ID = "org-1";

    @Mock
    private UserMigrationService userMigrationService;

    @InjectMocks
    private UserMigrationController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.initMocks(this);
    }

    @Test
    void getSampleMappingFileBulkUpload_delegatesToServiceWithPathVariableAsL0OrgId() throws Exception {
        ResponseEntity<ByteArrayResource> expected = ResponseEntity.ok(new ByteArrayResource(new byte[0]));
        when(userMigrationService.downloadBulkTransferSampleFile(ROOT_ORG_ID, ACCESS_TOKEN, L0_ORG_ID))
                .thenReturn(expected);

        ResponseEntity<ByteArrayResource> result =
                controller.getSampleMappingFileBulkUpload(ROOT_ORG_ID, ACCESS_TOKEN, L0_ORG_ID);

        assertSame(expected, result);
        verify(userMigrationService).downloadBulkTransferSampleFile(ROOT_ORG_ID, ACCESS_TOKEN, L0_ORG_ID);
    }

    @Test
    void bulkUploadOrgHierarchyMappingV2_delegatesToServiceWithPathVariableAsL0OrgId() {
        MultipartFile file = mock(MultipartFile.class);
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        when(userMigrationService.bulkUploadUserTransferV2(any(), any(), any(), any(), any()))
                .thenReturn(response);

        ResponseEntity<?> result = controller.bulkUploadOrgHierarchyMappingV2(
                ROOT_ORG_ID, file, L0_ORG_ID, ACCESS_TOKEN, ORG_ID);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        verify(userMigrationService).bulkUploadUserTransferV2(file, ROOT_ORG_ID, ACCESS_TOKEN, L0_ORG_ID, ORG_ID);
    }
}
