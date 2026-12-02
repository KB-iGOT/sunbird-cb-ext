package org.sunbird.workallocation.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.workallocation.service.AllocationService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class AllocationControllerTest {

    @Mock
    private AllocationService allocationService;

    private AllocationController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new AllocationController();
        java.lang.reflect.Field field = AllocationController.class.getDeclaredField("allocationService");
        field.setAccessible(true);
        field.set(controller, allocationService);
    }

    @Test
    void getWAPdf_success_returnsPdfBytes() throws Exception {
        byte[] pdfBytes = "pdf-content".getBytes();
        when(allocationService.getWaPdf(anyString(), anyString())).thenReturn(pdfBytes);

        ResponseEntity<?> response = controller.getWAPdf("user1", "wa1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(pdfBytes, response.getBody());
    }

    @Test
    void getWAPdf_nullBytes_throwsInternalError() throws Exception {
        when(allocationService.getWaPdf(anyString(), anyString())).thenReturn(null);

        assertEquals(true, assertThrowsInternalError(() -> controller.getWAPdf("user1", "wa1")));
    }

    @Test
    void getWAPdf_serviceThrows_leadsToInternalError() throws Exception {
        when(allocationService.getWaPdf(anyString(), anyString())).thenThrow(new RuntimeException("boom"));

        assertEquals(true, assertThrowsInternalError(() -> controller.getWAPdf("user1", "wa1")));
    }

    private boolean assertThrowsInternalError(ThrowingRunnable runnable) {
        try {
            runnable.run();
            return false;
        } catch (InternalError e) {
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }
}
