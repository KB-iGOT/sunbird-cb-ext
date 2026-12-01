package org.sunbird.calendar.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.calendar.service.CalendarBulkUploadService;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;

import java.lang.reflect.Field;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class CalendarBulkUploadControllerTest {

    @Mock private CalendarBulkUploadService calendarBulkUploadService;

    private CalendarBulkUploadController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new CalendarBulkUploadController();
        setField("calendarBulkUploadService", calendarBulkUploadService);
    }

    private void setField(String name, Object value) throws Exception {
        Field field = CalendarBulkUploadController.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(controller, value);
    }

    @Test
    void bulkUploadCalendarEvent_success_returnsServiceResponseCode() {
        SBApiResponse serviceResponse = new SBApiResponse();
        serviceResponse.setResponseCode(HttpStatus.OK);
        serviceResponse.getParams().setStatus(Constants.SUCCESSFUL);
        when(calendarBulkUploadService.bulkUploadCalendarEvent(any(), anyString(), anyString(), anyString()))
                .thenReturn(serviceResponse);

        MockMultipartFile file = new MockMultipartFile("file", "f.xlsx", "application/octet-stream", new byte[]{1});

        ResponseEntity<?> response = controller.bulkUploadCalendarEvent(file, "org1", "channel1", "token1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(serviceResponse, response.getBody());
    }

    @Test
    void bulkUploadCalendarEvent_serviceThrowsException_returnsBadRequest() {
        when(calendarBulkUploadService.bulkUploadCalendarEvent(any(), anyString(), anyString(), anyString()))
                .thenThrow(new RuntimeException("service failure"));

        MockMultipartFile file = new MockMultipartFile("file", "f.xlsx", "application/octet-stream", new byte[]{1});

        ResponseEntity<?> response = controller.bulkUploadCalendarEvent(file, "org1", "channel1", "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        SBApiResponse body = (SBApiResponse) response.getBody();
        assertEquals(Constants.FAILED, body.getParams().getStatus());
    }

    @Test
    void bulkUploadCalendarEvent_malformedChannelName_returnsBadRequest() {
        MockMultipartFile file = new MockMultipartFile("file", "f.xlsx", "application/octet-stream", new byte[]{1});

        // "%" is not a valid URL-encoded escape sequence, so ProjectUtil.decodeUrl throws
        // IllegalArgumentException, which is caught by the controller's catch block.
        ResponseEntity<?> response = controller.bulkUploadCalendarEvent(file, "org1", "%", "token1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        SBApiResponse body = (SBApiResponse) response.getBody();
        assertEquals(Constants.FAILED, body.getParams().getStatus());
    }
}
