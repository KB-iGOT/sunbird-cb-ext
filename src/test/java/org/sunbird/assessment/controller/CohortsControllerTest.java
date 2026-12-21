package org.sunbird.assessment.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.assessment.repo.CohortUsers;
import org.sunbird.assessment.service.CohortsService;
import org.sunbird.common.model.SBApiResponse;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CohortsControllerTest {

    @Mock
    private CohortsService cohortsServ;

    private CohortsController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new CohortsController(cohortsServ);
    }

    private SBApiResponse sbResponse(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    @Test
    void getTopPerformers_delegatesToService() throws Exception {
        List<CohortUsers> users = Collections.singletonList(new CohortUsers());
        when(cohortsServ.getTopPerformers(anyString(), anyString(), anyString(), anyInt())).thenReturn(users);

        ResponseEntity<List<CohortUsers>> response =
                controller.getTopPerformers("resource1", "root1", "user1", 20);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(users, response.getBody());
        verify(cohortsServ).getTopPerformers("root1", "resource1", "user1", 20);
    }

    @Test
    void getActiveUsers_tokenWithBearerPrefix_stripsPrefixAndDelegates() throws Exception {
        List<CohortUsers> users = Collections.singletonList(new CohortUsers());
        when(cohortsServ.getActiveUsers(anyString(), anyString(), anyString(), anyString(), anyString(), anyInt(), anyBoolean()))
                .thenReturn(users);

        ResponseEntity<List<CohortUsers>> response = controller.getActiveUsers(
                "Bearer token1", "org1", "content1", "root1", "user1", 50, false);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(cohortsServ).getActiveUsers("token1", "org1", "root1", "content1", "user1", 50, false);
    }

    @Test
    void autoEnrollmentInCourse_tokenWithBearerPrefix_stripsPrefixAndDelegates() throws Exception {
        when(cohortsServ.autoEnrollmentInCourseV2(anyString(), anyString(), anyString(), anyString(), anyString(), any()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.autoEnrollmentInCourse(
                "Bearer token1", "org1", "course1", "root1", "user1", "en");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(cohortsServ).autoEnrollmentInCourseV2("token1", "org1", "root1", "course1", "user1", "en");
    }

    @Test
    void getTopPerformersForResource_delegatesToService() throws Exception {
        List<CohortUsers> users = Collections.singletonList(new CohortUsers());
        when(cohortsServ.getTopPerformers(anyString(), anyString(), anyString(), anyInt())).thenReturn(users);

        ResponseEntity<List<CohortUsers>> response =
                controller.getTopPerformersForResource("resource1", "root1", "user1", 20);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(cohortsServ).getTopPerformers("root1", "resource1", "user1", 20);
    }

    @Test
    void getActiveUsersForResource_delegatesToService() throws Exception {
        List<CohortUsers> users = Collections.singletonList(new CohortUsers());
        when(cohortsServ.getActiveUsers(anyString(), anyString(), anyString(), anyString(), anyString(), anyInt(), anyBoolean()))
                .thenReturn(users);

        ResponseEntity<List<CohortUsers>> response = controller.getActiveUsersForResource(
                "token1", "org1", "content1", "root1", "user1", 50, false);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(cohortsServ).getActiveUsers("token1", "org1", "root1", "content1", "user1", 50, false);
    }

    @Test
    void userAutoEnrollment_delegatesToService() throws Exception {
        when(cohortsServ.autoEnrollmentInCourseV2(anyString(), anyString(), anyString(), anyString(), anyString(), any()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.userAutoEnrollment(
                "token1", "org1", "course1", "root1", "user1", "en");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(cohortsServ).autoEnrollmentInCourseV2("token1", "org1", "root1", "course1", "user1", "en");
    }
}
