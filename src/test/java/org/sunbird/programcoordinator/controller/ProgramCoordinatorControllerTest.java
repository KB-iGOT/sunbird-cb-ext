package org.sunbird.programcoordinator.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.programcoordinator.dto.ProgramCoordinatorUpsertRequest;
import org.sunbird.programcoordinator.service.ProgramCoordinatorService;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ProgramCoordinatorControllerTest {

    @Mock
    private ProgramCoordinatorService programCoordinatorService;

    private ProgramCoordinatorController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new ProgramCoordinatorController(programCoordinatorService);
    }

    private SBApiResponse sbResponse(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    @Test
    void upsertCoordinator_delegatesToService() {
        List<ProgramCoordinatorUpsertRequest> requestBody =
                Collections.singletonList(new ProgramCoordinatorUpsertRequest());
        when(programCoordinatorService.upsert(anyString(), anyList(), anyString()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.upsertCoordinator("prog1", "token1", requestBody);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(programCoordinatorService).upsert("prog1", requestBody, "token1");
    }

    @Test
    void listCoordinators_delegatesToService() {
        Map<String, Object> request = new HashMap<>();
        when(programCoordinatorService.list(anyString(), anyMap(), anyString()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<?> response = controller.listCoordinators("prog1", request, "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(programCoordinatorService).list("prog1", request, "token1");
    }

    @Test
    void getProgramCoordinators_delegatesToService() {
        when(programCoordinatorService.getProgramCoordinator(anyString(), anyString()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.getProgramCoordinators("prog1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(programCoordinatorService).getProgramCoordinator("prog1", "token1");
    }

    @Test
    void getCoordinatorRoles_delegatesToService() {
        when(programCoordinatorService.getCoordinatorRoles(anyString()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.getCoordinatorRoles("token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(programCoordinatorService).getCoordinatorRoles("token1");
    }

    @Test
    void upsertByAdmin_delegatesToService() {
        List<ProgramCoordinatorUpsertRequest> requests =
                Collections.singletonList(new ProgramCoordinatorUpsertRequest());
        when(programCoordinatorService.upsertByAdmin(anyString(), anyList(), anyString()))
                .thenReturn(sbResponse(HttpStatus.OK));

        ResponseEntity<SBApiResponse> response = controller.upsertByAdmin("prog1", requests, "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(programCoordinatorService).upsertByAdmin("prog1", requests, "token1");
    }
}
