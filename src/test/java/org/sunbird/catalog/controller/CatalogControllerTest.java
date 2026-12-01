package org.sunbird.catalog.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.catalog.model.Catalog;
import org.sunbird.catalog.service.CatalogServiceImpl;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.ProjectUtil;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class CatalogControllerTest {

    @Mock
    private CatalogServiceImpl catalogService;

    private CatalogController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new CatalogController();
        java.lang.reflect.Field field = CatalogController.class.getDeclaredField("catalogService");
        field.setAccessible(true);
        field.set(controller, catalogService);
    }

    @Test
    void getCatalog_returnsOk() {
        Catalog catalog = new Catalog();
        when(catalogService.getCatalog(anyString(), anyBoolean())).thenReturn(catalog);

        ResponseEntity<Catalog> response = controller.getCatalog("token", true);
        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void getSectors_returnsServiceResponseCode() {
        SBApiResponse serviceResponse = ProjectUtil.createDefaultResponse(Constants.API_SECTOR_LIST);
        when(catalogService.getSectors()).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.getSectors();
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void readSector_returnsServiceResponseCode() {
        SBApiResponse serviceResponse = ProjectUtil.createDefaultResponse(Constants.API_SECTOR_READ);
        serviceResponse.setResponseCode(HttpStatus.NOT_FOUND);
        when(catalogService.readSector(anyString())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.readSector("sector1");
        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void createSector_returnsServiceResponseCode() {
        SBApiResponse serviceResponse = ProjectUtil.createDefaultResponse(Constants.API_SECTOR_CREATE);
        when(catalogService.createSector(anyMap())).thenReturn(serviceResponse);

        Map<String, Object> request = new HashMap<>();
        ResponseEntity<SBApiResponse> response = controller.createSector(request);
        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void createSubSector_returnsServiceResponseCode() {
        SBApiResponse serviceResponse = ProjectUtil.createDefaultResponse(Constants.API_SUB_SECTOR_CREATE);
        serviceResponse.setResponseCode(HttpStatus.BAD_REQUEST);
        when(catalogService.createSubSector(anyMap())).thenReturn(serviceResponse);

        Map<String, Object> request = new HashMap<>();
        ResponseEntity<SBApiResponse> response = controller.createSubSector(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }
}
