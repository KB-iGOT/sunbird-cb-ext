package org.sunbird.progress.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SunbirdApiRequest;
import org.sunbird.progress.model.MandatoryContentResponse;
import org.sunbird.progress.service.MandatoryContentService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class MandatoryContentControllerTest {

    @Mock private MandatoryContentService service;

    private MandatoryContentController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new MandatoryContentController();
        java.lang.reflect.Field field = MandatoryContentController.class.getDeclaredField("service");
        field.setAccessible(true);
        field.set(controller, service);
    }

    @Test
    void getMandatoryContentStatus_returnsOkWithServiceResult() {
        MandatoryContentResponse mandatoryResponse = new MandatoryContentResponse();
        when(service.getMandatoryContentStatusForUser(anyString(), anyString(), anyString(), anyString()))
                .thenReturn(mandatoryResponse);

        ResponseEntity<MandatoryContentResponse> response =
                controller.getMandatoryContentStatus("token", "rootOrg1", "org1", "user1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(mandatoryResponse, response.getBody());
    }

    @Test
    void getUserProgress_returnsOkWithServiceResult() {
        Map<String, Object> result = new HashMap<>();
        result.put("status", "SUCCESS");
        when(service.getUserProgress(any(SunbirdApiRequest.class), anyString(), anyString(), anyString()))
                .thenReturn(result);

        ResponseEntity<Map<String, Object>> response =
                controller.getUserProgress(new SunbirdApiRequest(), "token", "rootOrg1", "channel1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(result, response.getBody());
    }

    @Test
    void getUserProgressV2_returnsServiceResponseCode() {
        SBApiResponse apiResponse = new SBApiResponse("test.api");
        apiResponse.setResponseCode(HttpStatus.OK);
        when(service.getUserProgressV2(anyMap(), anyString(), anyString(), anyString())).thenReturn(apiResponse);

        ResponseEntity<SBApiResponse> response =
                controller.getUserProgressV2(new HashMap<>(), "token", "rootOrg1", "channel1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }
}
