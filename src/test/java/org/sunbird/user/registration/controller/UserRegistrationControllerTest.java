package org.sunbird.user.registration.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.user.registration.model.UserRegistrationInfo;
import org.sunbird.user.registration.service.UserRegistrationService;

import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class UserRegistrationControllerTest {

    @Mock private UserRegistrationService userRegService;

    private UserRegistrationController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new UserRegistrationController();
        controller.userRegService = userRegService;
    }

    private SBApiResponse responseWith(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    @Test
    void registerUser_returnsServiceResponse() throws Exception {
        when(userRegService.registerUser(any(UserRegistrationInfo.class))).thenReturn(responseWith(HttpStatus.OK));

        ResponseEntity<SBApiResponse> out = controller.registerUser(new UserRegistrationInfo());

        assertEquals(HttpStatus.OK, out.getStatusCode());
    }

    @Test
    void getUserRegistrationDetails_returnsServiceResponse() throws Exception {
        when(userRegService.getUserRegistrationDetails(anyString())).thenReturn(responseWith(HttpStatus.OK));

        ResponseEntity<SBApiResponse> out = controller.getUserRegistrationDetails("REG-1");

        assertEquals(HttpStatus.OK, out.getStatusCode());
    }

    @Test
    void getUserRegistrationDetails_notFoundPropagatesStatus() throws Exception {
        when(userRegService.getUserRegistrationDetails(anyString())).thenReturn(responseWith(HttpStatus.INTERNAL_SERVER_ERROR));

        ResponseEntity<SBApiResponse> out = controller.getUserRegistrationDetails("REG-missing");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, out.getStatusCode());
    }

    @Test
    void getDeptDetails_returnsServiceResponse() throws Exception {
        when(userRegService.getDeptDetails()).thenReturn(responseWith(HttpStatus.OK));

        ResponseEntity<SBApiResponse> out = controller.getDeptDetails();

        assertEquals(HttpStatus.OK, out.getStatusCode());
    }

    @Test
    void generateOTP_returnsServiceResponse() throws Exception {
        Map<String, Object> request = Collections.singletonMap("request", Collections.singletonMap("key", "a@b.com"));
        when(userRegService.generateOTP(anyMap())).thenReturn(responseWith(HttpStatus.ACCEPTED));

        ResponseEntity<SBApiResponse> out = controller.generateOTP(request);

        assertEquals(HttpStatus.ACCEPTED, out.getStatusCode());
    }

    @Test
    void getApprovedDomain_returnsServiceResponse() throws Exception {
        when(userRegService.getApprovedDomains()).thenReturn(responseWith(HttpStatus.OK));

        ResponseEntity<SBApiResponse> out = controller.getApprovedDomain();

        assertEquals(HttpStatus.OK, out.getStatusCode());
    }
}
