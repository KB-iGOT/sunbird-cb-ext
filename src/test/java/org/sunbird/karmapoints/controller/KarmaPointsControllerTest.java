package org.sunbird.karmapoints.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.karmapoints.model.ClaimKarmaPointsRequest;
import org.sunbird.karmapoints.model.KarmaPointsRequest;
import org.sunbird.karmapoints.service.KarmaPointsService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KarmaPointsControllerTest {

    @Mock
    private KarmaPointsService karmaPointsService;

    private KarmaPointsController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new KarmaPointsController(karmaPointsService);
    }

    @Test
    void fetchKarmaPointsData_success_returnsOkWithData() throws Exception {
        KarmaPointsRequest request = new KarmaPointsRequest();
        request.setLimit(10);
        request.setOffset(0L);

        Map<String, Object> responseMap = new HashMap<>();
        responseMap.put("total", 5);
        when(karmaPointsService.fetchKarmaPointsData(anyString(), any(KarmaPointsRequest.class)))
                .thenReturn(responseMap);

        ResponseEntity<Map<String, Object>> response = controller.fetchKarmaPointsData(request, "org1", "user1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(responseMap, response.getBody());
        verify(karmaPointsService).fetchKarmaPointsData("user1", request);
    }

    @Test
    void fetchKarmaPointsData_serviceThrows_propagatesException() {
        KarmaPointsRequest request = new KarmaPointsRequest();
        when(karmaPointsService.fetchKarmaPointsData(anyString(), any(KarmaPointsRequest.class)))
                .thenThrow(new RuntimeException("service failure"));

        assertThrows(RuntimeException.class,
                () -> controller.fetchKarmaPointsData(request, "org1", "user1"));
    }

    @Test
    void readCourseKp_success_returnsOkWithData() throws Exception {
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put("courseId", "course1");

        Map<String, Object> responseMap = new HashMap<>();
        responseMap.put("points", 20);
        when(karmaPointsService.fetchKarmaPointsUserCourse(anyString(), anyMap())).thenReturn(responseMap);

        ResponseEntity<Map<String, Object>> response = controller.readCourseKp(requestBody, "user1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(responseMap, response.getBody());
        verify(karmaPointsService).fetchKarmaPointsUserCourse("user1", requestBody);
    }

    @Test
    void readCourseKp_serviceThrows_propagatesException() {
        Map<String, Object> requestBody = new HashMap<>();
        when(karmaPointsService.fetchKarmaPointsUserCourse(anyString(), anyMap()))
                .thenThrow(new RuntimeException("service failure"));

        assertThrows(RuntimeException.class, () -> controller.readCourseKp(requestBody, "user1"));
    }

    @Test
    void claimACBPKarmaPoints_success_returnsOk() throws Exception {
        ClaimKarmaPointsRequest request = new ClaimKarmaPointsRequest();
        request.setUserId("user1");
        request.setCourseId("course1");

        ResponseEntity<Map<String, Object>> response = controller.claimACBPKarmaPoints(request);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(karmaPointsService).claimKarmaPoints(request);
    }

    @Test
    void claimACBPKarmaPoints_serviceThrows_propagatesException() {
        ClaimKarmaPointsRequest request = new ClaimKarmaPointsRequest();
        org.mockito.Mockito.doThrow(new RuntimeException("service failure"))
                .when(karmaPointsService).claimKarmaPoints(request);

        assertThrows(RuntimeException.class, () -> controller.claimACBPKarmaPoints(request));
    }

    @Test
    void totalKarmaPoints_success_returnsOkWithData() {
        Map<String, Object> responseMap = new HashMap<>();
        responseMap.put("total", 100);
        when(karmaPointsService.userTotalKarmaPoints(anyString())).thenReturn(responseMap);

        ResponseEntity<Map<String, Object>> response = controller.totalKarmaPoints("user1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(responseMap, response.getBody());
        verify(karmaPointsService).userTotalKarmaPoints("user1");
    }

    @Test
    void totalKarmaPoints_serviceThrows_propagatesException() {
        when(karmaPointsService.userTotalKarmaPoints(anyString()))
                .thenThrow(new RuntimeException("service failure"));

        assertThrows(RuntimeException.class, () -> controller.totalKarmaPoints("user1"));
    }
}
