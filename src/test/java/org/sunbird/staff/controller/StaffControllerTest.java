package org.sunbird.staff.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.staff.model.StaffInfo;
import org.sunbird.staff.service.StaffService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class StaffControllerTest {

    @Mock
    private StaffService staffService;

    private StaffController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new StaffController(staffService);
    }

    @Test
    void createStaffDetails_success_returnsOkResponse() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        when(staffService.submitStaffDetails(any(), anyString())).thenReturn(response);

        StaffInfo requestBody = new StaffInfo();
        ResponseEntity<?> result = controller.createStaffDetails("user1", requestBody);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertNotNull(result.getBody());
    }

    @Test
    void createStaffDetails_error_returnsErrorResponse() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        when(staffService.submitStaffDetails(any(), anyString())).thenReturn(response);

        StaffInfo requestBody = new StaffInfo();
        ResponseEntity<?> result = controller.createStaffDetails("user1", requestBody);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getStatusCode());
    }

    @Test
    void getStaffDetails_success_returnsOkResponse() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        when(staffService.getStaffDetails(anyString())).thenReturn(response);

        ResponseEntity<?> result = controller.getStaffDetails("org1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertNotNull(result.getBody());
    }

    @Test
    void getStaffDetails_error_returnsErrorResponse() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.NOT_FOUND);
        when(staffService.getStaffDetails(anyString())).thenReturn(response);

        ResponseEntity<?> result = controller.getStaffDetails("org1");

        assertEquals(HttpStatus.NOT_FOUND, result.getStatusCode());
    }

    @Test
    void updateStaffDetails_success_returnsOkResponse() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        when(staffService.updateStaffDetails(any(), anyString())).thenReturn(response);

        StaffInfo requestBody = new StaffInfo();
        ResponseEntity<?> result = controller.updateStaffDetails("user1", requestBody);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertNotNull(result.getBody());
    }

    @Test
    void updateStaffDetails_error_returnsErrorResponse() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.BAD_REQUEST);
        when(staffService.updateStaffDetails(any(), anyString())).thenReturn(response);

        StaffInfo requestBody = new StaffInfo();
        ResponseEntity<?> result = controller.updateStaffDetails("user1", requestBody);

        assertEquals(HttpStatus.BAD_REQUEST, result.getStatusCode());
    }

    @Test
    void deleteStaffDetails_success_returnsOkResponse() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        when(staffService.deleteStaffDetails(anyString(), anyString())).thenReturn(response);

        ResponseEntity<?> result = controller.deleteStaffDetails("org1", "staff1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertNotNull(result.getBody());
    }

    @Test
    void deleteStaffDetails_error_returnsErrorResponse() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        when(staffService.deleteStaffDetails(anyString(), anyString())).thenReturn(response);

        ResponseEntity<?> result = controller.deleteStaffDetails("org1", "staff1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getStatusCode());
    }

    @Test
    void getStaffHistoryDetails_success_returnsOkResponse() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        when(staffService.getStaffAudit(anyString())).thenReturn(response);

        ResponseEntity<?> result = controller.getStaffHistoryDetails("org1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertNotNull(result.getBody());
    }

    @Test
    void getStaffHistoryDetails_error_returnsErrorResponse() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.NOT_FOUND);
        when(staffService.getStaffAudit(anyString())).thenReturn(response);

        ResponseEntity<?> result = controller.getStaffHistoryDetails("org1");

        assertEquals(HttpStatus.NOT_FOUND, result.getStatusCode());
    }
}
