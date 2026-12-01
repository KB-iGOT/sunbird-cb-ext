package org.sunbird.user.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.telemetry.model.LastLoginInfo;
import org.sunbird.user.service.UserUtilityService;

import java.util.Collections;
import java.util.Date;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class UserUtilityControllerTest {

    @Mock private UserUtilityService userUtilService;

    private UserUtilityController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new UserUtilityController();
        controller.userUtilService = userUtilService;
    }

    private SBApiResponse responseWith(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    @Test
    void updateLogin_returnsOkWithServiceResult() {
        Map<String, Object> result = Collections.singletonMap("u1", Boolean.TRUE);
        when(userUtilService.updateLogin(any(LastLoginInfo.class))).thenReturn(result);

        LastLoginInfo info = new LastLoginInfo("u1", 1L, new Date(), "org1");
        ResponseEntity<Map<String, Object>> out = controller.updateLogin(info);

        assertEquals(HttpStatus.OK, out.getStatusCode());
        assertEquals(Boolean.TRUE, out.getBody().get("u1"));
    }

    @Test
    void recommendContent_returnsServiceResponse() {
        when(userUtilService.recommendContent(anyString(), anyMap())).thenReturn(responseWith(HttpStatus.OK));

        ResponseEntity<SBApiResponse> out = controller.recommendContent("token123", Collections.emptyMap());

        assertEquals(HttpStatus.OK, out.getStatusCode());
    }

    @Test
    void recommendContent_propagatesErrorStatus() {
        when(userUtilService.recommendContent(anyString(), anyMap())).thenReturn(responseWith(HttpStatus.BAD_REQUEST));

        ResponseEntity<SBApiResponse> out = controller.recommendContent("token123", Collections.emptyMap());

        assertEquals(HttpStatus.BAD_REQUEST, out.getStatusCode());
    }

    @Test
    void searchChatbotUser_returnsServiceResponse() {
        when(userUtilService.searchChatbotUser(anyMap())).thenReturn(responseWith(HttpStatus.OK));

        ResponseEntity<SBApiResponse> out = controller.searchChatbotUser(Collections.emptyMap());

        assertEquals(HttpStatus.OK, out.getStatusCode());
    }

    @Test
    void searchChatbotUser_propagatesNotFoundStatus() {
        when(userUtilService.searchChatbotUser(anyMap())).thenReturn(responseWith(HttpStatus.NOT_FOUND));

        ResponseEntity<SBApiResponse> out = controller.searchChatbotUser(Collections.emptyMap());

        assertEquals(HttpStatus.NOT_FOUND, out.getStatusCode());
    }
}
