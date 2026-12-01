package org.sunbird.walloffame.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.walloffame.service.WallOfFameService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class WallOfFameControllerTest {

    @Mock private WallOfFameService wallOfFameService;

    private WallOfFameController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new WallOfFameController();
        java.lang.reflect.Field field = WallOfFameController.class.getDeclaredField("wallOfFameService");
        field.setAccessible(true);
        field.set(controller, wallOfFameService);
    }

    private SBApiResponse okResponse() {
        SBApiResponse response = new SBApiResponse("test.api");
        response.setResponseCode(HttpStatus.OK);
        return response;
    }

    @Test
    void fetchWallOfFameData_returnsOk() {
        Map<String, Object> data = new HashMap<>();
        data.put("title", "December 2025");
        when(wallOfFameService.fetchWallOfFameData()).thenReturn(data);

        ResponseEntity<Map<String, Object>> response = controller.fetchWallOfFameData();

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(data, response.getBody());
    }

    @Test
    void learnerLeaderBoard_returnsServiceResponseCode() throws Exception {
        when(wallOfFameService.learnerLeaderBoard(anyString(), anyString())).thenReturn(okResponse());

        ResponseEntity<SBApiResponse> response = controller.learnerLeaderBoard("token", "rootOrg1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void fetchingTopLearners_returnsServiceResponseCode() throws Exception {
        when(wallOfFameService.fetchingTop10Learners(anyString(), anyString())).thenReturn(okResponse());

        ResponseEntity<SBApiResponse> response = controller.fetchingTopLearners("token", "ministryOrg1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void getUserLeaderBoard_returnsServiceResponseCode() {
        when(wallOfFameService.getUserLeaderBoard(anyString())).thenReturn(okResponse());

        ResponseEntity<SBApiResponse> response = controller.getUserLeaderBoard("token");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void getMdoLeaderBoard_returnsServiceResponseCode() {
        when(wallOfFameService.getMdoLeaderBoard()).thenReturn(okResponse());

        ResponseEntity<SBApiResponse> response = controller.getMdoLeaderBoard();

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void getStateMdoLeaderBoard_returnsServiceResponseCode() {
        when(wallOfFameService.getStateMdoLeaderBoard(anyMap())).thenReturn(okResponse());

        ResponseEntity<SBApiResponse> response = controller.getStateMdoLeaderBoard(new HashMap<>());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void fetchingStateTopLearners_returnsServiceResponseCode() throws Exception {
        when(wallOfFameService.fetchingStateTop10Learners(anyString(), anyString())).thenReturn(okResponse());

        ResponseEntity<SBApiResponse> response = controller.fetchingStateTopLearners("token", "state1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }
}
