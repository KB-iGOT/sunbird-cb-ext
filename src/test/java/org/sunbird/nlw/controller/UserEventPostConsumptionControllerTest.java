package org.sunbird.nlw.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.nlw.service.UserEventPostConsumptionService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

class UserEventPostConsumptionControllerTest {

    @Mock
    private UserEventPostConsumptionService nlwService;

    private UserEventPostConsumptionController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new UserEventPostConsumptionController();
        java.lang.reflect.Field field = UserEventPostConsumptionController.class.getDeclaredField("nlwService");
        field.setAccessible(true);
        field.set(controller, nlwService);
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_delegatesAndReturnsServiceResponseCode() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        when(nlwService.processEventUsersForCertificateAndKarmaPoints(any())).thenReturn(response);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        ResponseEntity<?> result = controller.processEventUsersForCertificateAndKarmaPoints(file);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(response, result.getBody());
    }

    @Test
    void processEventUsersForStatus_delegatesAndReturnsServiceResponseCode() throws Exception {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        when(nlwService.processEventUsersForStatus(any())).thenReturn(response);

        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", new byte[0]);
        ResponseEntity<?> result = controller.processEventUsersForStatus(file);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getStatusCode());
        assertEquals(response, result.getBody());
    }
}
