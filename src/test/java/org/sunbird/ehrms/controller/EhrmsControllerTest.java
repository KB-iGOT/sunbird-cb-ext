package org.sunbird.ehrms.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.ehrms.service.EhrmsService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class EhrmsControllerTest {

    @Mock
    private EhrmsService ehrmsService;

    private EhrmsController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new EhrmsController(ehrmsService);
    }

    @Test
    void fetchEhrmsProfileDetail_success_returnsOkResponse() throws Exception {
        SBApiResponse serviceResponse = new SBApiResponse();
        serviceResponse.setResponseCode(HttpStatus.OK);
        when(ehrmsService.fetchEhrmsProfileDetail(anyString(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.fetchEhrmsProfileDetail("authToken1", "user1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(serviceResponse, response.getBody());
        verify(ehrmsService).fetchEhrmsProfileDetail("user1", "authToken1");
    }

    @Test
    void fetchEhrmsProfileDetail_serviceFailure_returnsErrorStatus() throws Exception {
        SBApiResponse serviceResponse = new SBApiResponse();
        serviceResponse.setResponseCode(HttpStatus.BAD_REQUEST);
        when(ehrmsService.fetchEhrmsProfileDetail(anyString(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<SBApiResponse> response = controller.fetchEhrmsProfileDetail("authToken2", "user2");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        assertEquals(serviceResponse, response.getBody());
    }
}
