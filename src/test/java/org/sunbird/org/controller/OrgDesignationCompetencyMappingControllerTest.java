package org.sunbird.org.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.web.multipart.MultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.org.service.OrgDesignationCompetencyMappingService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrgDesignationCompetencyMappingControllerTest {

    @Mock
    private OrgDesignationCompetencyMappingService orgDesignationCompetencyMappingService;

    private OrgDesignationCompetencyMappingController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new OrgDesignationCompetencyMappingController(orgDesignationCompetencyMappingService);
    }

    @Test
    void getSampleCompetencyMappingFileBulkUpload_success_delegatesToService() {
        ResponseEntity<ByteArrayResource> serviceResponse =
                new ResponseEntity<>(new ByteArrayResource("sample".getBytes()), HttpStatus.OK);
        when(orgDesignationCompetencyMappingService.bulkUploadOrganisationCompetencyMapping(
                anyString(), anyString(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.getSampleCompetencyMappingFileBulkUpload(
                "org1", "framework1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        verify(orgDesignationCompetencyMappingService)
                .bulkUploadOrganisationCompetencyMapping("org1", "token1", "framework1");
    }

    @Test
    void getSampleCompetencyMappingFileBulkUpload_serviceReturnsError_propagatesStatus() {
        ResponseEntity<ByteArrayResource> serviceResponse =
                new ResponseEntity<>(HttpStatus.INTERNAL_SERVER_ERROR);
        when(orgDesignationCompetencyMappingService.bulkUploadOrganisationCompetencyMapping(
                anyString(), anyString(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.getSampleCompetencyMappingFileBulkUpload(
                "org1", "framework1", "token1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void bulkUploadCompetencyDesignationMapping_success_returnsOk() {
        MultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b,c".getBytes());
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.OK);
        when(orgDesignationCompetencyMappingService.bulkUploadCompetencyDesignationMapping(
                file, "org1", "token1", "framework1")).thenReturn(uploadResponse);

        ResponseEntity<?> response = controller.bulkUploadCompetencyDesignationMapping(
                "org1", file, "framework1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(uploadResponse, response.getBody());
    }

    @Test
    void bulkUploadCompetencyDesignationMapping_serviceReturnsBadRequest_propagatesStatus() {
        MultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b,c".getBytes());
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.setResponseCode(HttpStatus.BAD_REQUEST);
        when(orgDesignationCompetencyMappingService.bulkUploadCompetencyDesignationMapping(
                file, "org1", "token1", "framework1")).thenReturn(uploadResponse);

        ResponseEntity<?> response = controller.bulkUploadCompetencyDesignationMapping(
                "org1", file, "framework1", "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void getBulkUploadDetails_success_returnsOk() {
        SBApiResponse detailsResponse = new SBApiResponse();
        detailsResponse.setResponseCode(HttpStatus.OK);
        when(orgDesignationCompetencyMappingService.getBulkUploadDetailsForCompetencyDesignationMapping(
                "org1", "rootOrg1", "token1")).thenReturn(detailsResponse);

        ResponseEntity<?> response = controller.getBulkUploadDetails("org1", "rootOrg1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(detailsResponse, response.getBody());
    }

    @Test
    void getBulkUploadDetails_serviceReturnsNotFound_propagatesStatus() {
        SBApiResponse detailsResponse = new SBApiResponse();
        detailsResponse.setResponseCode(HttpStatus.NOT_FOUND);
        when(orgDesignationCompetencyMappingService.getBulkUploadDetailsForCompetencyDesignationMapping(
                "org1", "rootOrg1", "token1")).thenReturn(detailsResponse);

        ResponseEntity<?> response = controller.getBulkUploadDetails("org1", "rootOrg1", "token1");

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void downloadFile_success_delegatesToService() {
        ResponseEntity<Object> serviceResponse = new ResponseEntity<>("file-content".getBytes(), HttpStatus.OK);
        doReturn(serviceResponse).when(orgDesignationCompetencyMappingService)
                .downloadFile("file.csv", "org1", "token1");

        ResponseEntity<?> response = controller.downloadFile("file.csv", "org1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(orgDesignationCompetencyMappingService).downloadFile("file.csv", "org1", "token1");
    }

    @Test
    void downloadFile_serviceReturnsNotFound_propagatesStatus() {
        ResponseEntity<Object> serviceResponse = new ResponseEntity<>(HttpStatus.NOT_FOUND);
        doReturn(serviceResponse).when(orgDesignationCompetencyMappingService)
                .downloadFile("missing.csv", "org1", "token1");

        ResponseEntity<?> response = controller.downloadFile("missing.csv", "org1", "token1");

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }
}
