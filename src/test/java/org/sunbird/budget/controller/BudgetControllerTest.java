package org.sunbird.budget.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.budget.model.BudgetDocInfo;
import org.sunbird.budget.model.BudgetInfo;
import org.sunbird.budget.service.BudgetService;
import org.sunbird.common.model.SBApiResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class BudgetControllerTest {

    @Mock
    private BudgetService budgetService;

    private BudgetController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new BudgetController(budgetService);
    }

    private SBApiResponse responseWithStatus(HttpStatus status) {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(status);
        return response;
    }

    @Test
    void createBudgetDetails_success_returnsOk() throws Exception {
        when(budgetService.submitBudgetDetails(any(BudgetInfo.class), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.OK));

        ResponseEntity<?> response = controller.createBudgetDetails("user1", new BudgetInfo());

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(budgetService).submitBudgetDetails(any(BudgetInfo.class), anyString());
    }

    @Test
    void createBudgetDetails_failure_returnsErrorStatus() throws Exception {
        when(budgetService.submitBudgetDetails(any(BudgetInfo.class), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.INTERNAL_SERVER_ERROR));

        ResponseEntity<?> response = controller.createBudgetDetails("user1", new BudgetInfo());

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void createBudgeProofDetails_success_returnsOk() throws Exception {
        when(budgetService.submitBudgetDocDetails(any(BudgetDocInfo.class), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.OK));

        ResponseEntity<?> response = controller.createBudgeProofDetails("user1", new BudgetDocInfo());

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(budgetService).submitBudgetDocDetails(any(BudgetDocInfo.class), anyString());
    }

    @Test
    void createBudgeProofDetails_failure_returnsErrorStatus() throws Exception {
        when(budgetService.submitBudgetDocDetails(any(BudgetDocInfo.class), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.BAD_REQUEST));

        ResponseEntity<?> response = controller.createBudgeProofDetails("user1", new BudgetDocInfo());

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void getBudgetDetails_success_returnsOk() throws Exception {
        when(budgetService.getBudgetDetails(anyString(), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.OK));

        ResponseEntity<?> response = controller.getBudgetDetails("org1", "2024");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(budgetService).getBudgetDetails("org1", "2024");
    }

    @Test
    void getBudgetDetails_failure_returnsErrorStatus() throws Exception {
        when(budgetService.getBudgetDetails(anyString(), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.NOT_FOUND));

        ResponseEntity<?> response = controller.getBudgetDetails("org1", "2024");

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void updateBudgetDetails_success_returnsOk() throws Exception {
        when(budgetService.updateBudgetDetails(any(BudgetInfo.class), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.OK));

        ResponseEntity<?> response = controller.updateBudgetDetails("user1", new BudgetInfo());

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(budgetService).updateBudgetDetails(any(BudgetInfo.class), anyString());
    }

    @Test
    void updateBudgetDetails_failure_returnsErrorStatus() throws Exception {
        when(budgetService.updateBudgetDetails(any(BudgetInfo.class), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.INTERNAL_SERVER_ERROR));

        ResponseEntity<?> response = controller.updateBudgetDetails("user1", new BudgetInfo());

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void deleteBudgetDetails_success_returnsOk() throws Exception {
        when(budgetService.deleteBudgetDetails(anyString(), anyString(), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.OK));

        ResponseEntity<?> response = controller.deleteBudgetDetails("org1", "id1", "2024");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(budgetService).deleteBudgetDetails("org1", "id1", "2024");
    }

    @Test
    void deleteBudgetDetails_failure_returnsErrorStatus() throws Exception {
        when(budgetService.deleteBudgetDetails(anyString(), anyString(), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.BAD_REQUEST));

        ResponseEntity<?> response = controller.deleteBudgetDetails("org1", "id1", "2024");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }

    @Test
    void deleteBudgetDocDetails_success_returnsOk() throws Exception {
        when(budgetService.deleteDocBudgetDetails(anyString(), anyString(), anyString(), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.OK));

        ResponseEntity<?> response = controller.deleteBudgetDocDetails("org1", "id1", "2024", "proof1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(budgetService).deleteDocBudgetDetails("org1", "id1", "2024", "proof1");
    }

    @Test
    void deleteBudgetDocDetails_failure_returnsErrorStatus() throws Exception {
        when(budgetService.deleteDocBudgetDetails(anyString(), anyString(), anyString(), anyString()))
                .thenReturn(responseWithStatus(HttpStatus.INTERNAL_SERVER_ERROR));

        ResponseEntity<?> response = controller.deleteBudgetDocDetails("org1", "id1", "2024", "proof1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
    }

    @Test
    void getBudgetHistoryDetails_success_returnsOk() throws Exception {
        when(budgetService.getBudgetAudit(anyString()))
                .thenReturn(responseWithStatus(HttpStatus.OK));

        ResponseEntity<?> response = controller.getBudgetHistoryDetails("org1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(budgetService).getBudgetAudit("org1");
    }

    @Test
    void getBudgetHistoryDetails_failure_returnsErrorStatus() throws Exception {
        when(budgetService.getBudgetAudit(anyString()))
                .thenReturn(responseWithStatus(HttpStatus.NOT_FOUND));

        ResponseEntity<?> response = controller.getBudgetHistoryDetails("org1");

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }
}
