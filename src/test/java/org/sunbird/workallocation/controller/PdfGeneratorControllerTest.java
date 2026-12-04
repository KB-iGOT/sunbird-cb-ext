package org.sunbird.workallocation.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.workallocation.model.PdfGeneratorRequest;
import org.sunbird.workallocation.service.PdfGeneratorService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class PdfGeneratorControllerTest {

    @Mock
    private PdfGeneratorService pdfGeneratorService;

    private PdfGeneratorController controller;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        controller = new PdfGeneratorController(pdfGeneratorService);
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

        assertThrows(InternalError.class, () -> controller.getWAPdf("wo1"));
    }

    @Test
    void generatePdf_success_returnsPdfBytes() throws Exception {
        byte[] pdfBytes = "pdf-bytes".getBytes();
        PdfGeneratorRequest request = new PdfGeneratorRequest();
        request.setTemplateId("template1");
        when(pdfGeneratorService.generatePdf(request)).thenReturn(pdfBytes);

        ResponseEntity<byte[]> response = controller.generatePdf(request);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(pdfBytes, response.getBody());
    }

    @Test
    void generatePdf_serviceThrows_propagatesException() throws Exception {
        PdfGeneratorRequest request = new PdfGeneratorRequest();
        when(pdfGeneratorService.generatePdf(request)).thenThrow(new RuntimeException("boom"));

        assertThrows(RuntimeException.class, () -> controller.generatePdf(request));
    }

    @Test
    void getWOPublishedPdf_success_returnsLink() {
        when(pdfGeneratorService.getPublishedPdfLink(anyString())).thenReturn("http://link/pdf");

        ResponseEntity<String> response = controller.getWOPublishedPdf("wo1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals("http://link/pdf", response.getBody());
    }

    @Test
    void getBatchSessionQRPdf_success_returnsPdfBytes() throws Exception {
        byte[] pdfBytes = "qr-pdf".getBytes();
        when(pdfGeneratorService.getBatchSessionQRPdf(anyString(), anyString(), anyString())).thenReturn(pdfBytes);

        ResponseEntity<?> response = controller.getBatchSessionQRPdf("token1", "course1", "batch1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(pdfBytes, response.getBody());
    }

    @Test
    void getQRStatus_success_returnsResponse() {
        SBApiResponse apiResponse = new SBApiResponse();
        apiResponse.setResponseCode(HttpStatus.OK);
        when(pdfGeneratorService.getQRStatus(anyString(), anyString())).thenReturn(apiResponse);

        ResponseEntity<SBApiResponse> response = controller.getQRStatus("course1", "batch1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals(apiResponse, response.getBody());
    }

    @Test
    void downloadEnrollmentQR_success_returnsPdfBytes() throws Exception {
        byte[] pdfBytes = "enrollment-qr".getBytes();
        when(pdfGeneratorService.getBatchEnrollmentQRPdf(anyString(), anyString(), anyString())).thenReturn(pdfBytes);

        ResponseEntity<byte[]> response = controller.downloadEnrollmentQR("token1", "course1", "batch1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(pdfBytes, response.getBody());
    }
}
