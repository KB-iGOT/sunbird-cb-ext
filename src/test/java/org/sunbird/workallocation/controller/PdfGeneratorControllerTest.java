package org.sunbird.workallocation.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.workallocation.service.PdfGeneratorService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class PdfGeneratorControllerTest {

    @Mock
    private PdfGeneratorService pdfGeneratorService;

    private PdfGeneratorController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new PdfGeneratorController();
        java.lang.reflect.Field field = PdfGeneratorController.class.getDeclaredField("pdfGeneratorService");
        field.setAccessible(true);
        field.set(controller, pdfGeneratorService);
    }

    @Test
    void getWAPdf_success_returnsPdfBytes() throws Exception {
        byte[] pdfBytes = "pdf-content".getBytes();
        when(pdfGeneratorService.generatePdf(anyString())).thenReturn(pdfBytes);

        ResponseEntity<?> response = controller.getWAPdf("wo1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(pdfBytes, response.getBody());
    }

    @Test
    void getWAPdf_nullBytes_throwsInternalError() throws Exception {
        when(pdfGeneratorService.generatePdf(anyString())).thenReturn(null);

        try {
            controller.getWAPdf("wo1");
            throw new AssertionError("Expected InternalError");
        } catch (InternalError expected) {
            // expected
        } catch (Exception e) {
            throw new AssertionError("Unexpected exception", e);
        }
    }
}
