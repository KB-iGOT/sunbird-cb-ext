package org.sunbird.course.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.ProjectUtil;
import org.sunbird.course.service.ExploreCourseService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class ExploreCourseControllerTest {

    @Mock private ExploreCourseService courseService;

    private ExploreCourseController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new ExploreCourseController();
        controller.courseService = courseService;
    }

    private SBApiResponse okResponse() {
        SBApiResponse response = ProjectUtil.createDefaultResponse("api.explore.course");
        response.setResponseCode(HttpStatus.OK);
        return response;
    }

    @Test
    void getPublicCourseList_returnsResponseFromService() {
        SBApiResponse response = okResponse();
        when(courseService.getExploreCourseList()).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.getPublicCourseList();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void getPublicCourseListWrapper_returnsResponseFromService() {
        SBApiResponse response = okResponse();
        when(courseService.getExploreCourseListWithToken(anyString())).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.getPublicCourseListWrapper("token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void refreshCourseListInCache_returnsResponseFromService() {
        SBApiResponse response = okResponse();
        when(courseService.refreshCache()).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.refreshCourseListInCache();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void getPublicCourseListV2_returnsResponseFromService() {
        SBApiResponse response = okResponse();
        when(courseService.getExploreCourseListV2()).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.getPublicCourseListV2();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void upsertCourse_returnsResponseFromService() {
        SBApiResponse response = okResponse();
        when(courseService.upsertExploreCourse(anyMap())).thenReturn(response);

        Map<String, Object> request = new HashMap<>();
        ResponseEntity<SBApiResponse> result = controller.upsertCourse(request);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void deleteExploreCourse_returnsResponseFromService() {
        SBApiResponse response = okResponse();
        when(courseService.deleteExploreCourse(anyString())).thenReturn(response);

        ResponseEntity<SBApiResponse> result = controller.deleteExploreCourse("course1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }
}
