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
import org.sunbird.org.service.OrgHierarchyService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;

class OrgHierarchyControllerTest {

    @Mock
    private OrgHierarchyService orgHierarchyService;

    private OrgHierarchyController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new OrgHierarchyController(orgHierarchyService);
    }

    @Test
    void getSampleMappingFileBulkUpload_success_returnsServiceResponse() {
        ResponseEntity<ByteArrayResource> serviceResponse =
                new ResponseEntity<>(new ByteArrayResource("sample".getBytes()), HttpStatus.OK);
        when(orgHierarchyService.bulkUploadOrganisationMapping(anyString(), anyString(), anyString()))
                .thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.getSampleMappingFileBulkUpload("org1", "token1", "framework1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(serviceResponse, response);
    }

    @Test
    void exportOrgHierarchyToExcel_success_returnsServiceResponse() {
        ResponseEntity<ByteArrayResource> serviceResponse =
                new ResponseEntity<>(new ByteArrayResource("export".getBytes()), HttpStatus.OK);
        when(orgHierarchyService.exportOrgHierarchyToExcel(anyString(), anyString()))
                .thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.exportOrgHierarchyToExcel("token1", "framework1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(serviceResponse, response);
    }

    @Test
    void bulkUploadOrgHierarchyMapping_success_returnsResponseWithServiceCode() {
        SBApiResponse apiResponse = new SBApiResponse();
        apiResponse.setResponseCode(HttpStatus.OK);
        MultipartFile file = new MockMultipartFile("file", "hierarchy.csv", "text/csv", "data".getBytes());
        when(orgHierarchyService.bulkUploadOrgHierarchyMapping(file, "org1", "token1", "framework1"))
                .thenReturn(apiResponse);

        ResponseEntity<?> response = controller.bulkUploadOrgHierarchyMapping("org1", file, "framework1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(apiResponse, response.getBody());
    }

    @Test
    void getBulkUploadDetails_success_returnsResponseWithServiceCode() {
        SBApiResponse apiResponse = new SBApiResponse();
        apiResponse.setResponseCode(HttpStatus.OK);
        when(orgHierarchyService.getBulkUploadDetailsForOrgHierarchyMapping(anyString(), anyString(), anyString()))
                .thenReturn(apiResponse);

        ResponseEntity<?> response = controller.getBulkUploadDetails("org1", "rootOrg1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(apiResponse, response.getBody());
    }

    @Test
    void downloadFile_success_returnsServiceResponse() {
        ResponseEntity<byte[]> serviceResponse = new ResponseEntity<>("file-content".getBytes(), HttpStatus.OK);
        doReturn(serviceResponse)
                .when(orgHierarchyService).downloadFile(anyString(), anyString(), anyString());

        ResponseEntity<?> response = controller.downloadFile("file1.csv", "rootOrg1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(serviceResponse, response);
    }
}
