package org.sunbird.calendar.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class EventUtilityServiceImplTest {

    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private CbExtServerProperties props;

    private EventUtilityServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new EventUtilityServiceImpl();
        service.outboundRequestHandlerService = outboundRequestHandlerService;
        service.props = props;

        when(props.getContentHost()).thenReturn("http://content-host");
        when(props.getEventCreateAPI()).thenReturn("/event/create");
        when(props.getEventPublishAPI()).thenReturn("/event/publish");
        when(props.getEventUpdateAPI()).thenReturn("/event/update");
        when(props.getSbApiKey()).thenReturn("sb-api-key");
        when(props.getKmBaseHost()).thenReturn("http://km-host");
        when(props.getKmCompositeSearchPath()).thenReturn("/composite/search");
    }

    private Map<String, Object> okResponse(Map<String, Object> result) {
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESPONSE_CODE, "OK");
        readData.put(Constants.RESULT, result);
        return readData;
    }

    // ---------- createEvent ----------

    @Test
    void createEvent_success_returnsResult() {
        Map<String, Object> eventMap = new HashMap<>();
        eventMap.put(Constants.IDENTIFIER, "ev1");
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.IDENTIFIER, "ev1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(okResponse(result));

        Map<String, Object> response = service.createEvent(eventMap, "token1");

        assertEquals(result, response);
    }

    @Test
    void createEvent_blankToken_stillSucceeds() {
        Map<String, Object> eventMap = new HashMap<>();
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.IDENTIFIER, "ev1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(okResponse(result));

        Map<String, Object> response = service.createEvent(eventMap, "");

        assertEquals(result, response);
    }

    @Test
    void createEvent_nullReadData_returnsNull() {
        Map<String, Object> eventMap = new HashMap<>();
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(null);

        assertNull(service.createEvent(eventMap, "token1"));
    }

    @Test
    void createEvent_nonOkResponseCode_returnsNull() {
        Map<String, Object> eventMap = new HashMap<>();
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(readData);

        assertNull(service.createEvent(eventMap, "token1"));
    }

    @Test
    void createEvent_emptyResult_returnsNull() {
        Map<String, Object> eventMap = new HashMap<>();
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(okResponse(new HashMap<>()));

        assertNull(service.createEvent(eventMap, "token1"));
    }

    @Test
    void createEvent_exceptionThrown_returnsNull() {
        Map<String, Object> eventMap = new HashMap<>();
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenThrow(new RuntimeException("network down"));

        assertNull(service.createEvent(eventMap, "token1"));
    }

    // ---------- publishEvent ----------

    @Test
    void publishEvent_success_returnsResult() {
        Map<String, Object> eventMap = new HashMap<>();
        eventMap.put(Constants.IDENTIFIER, "ev1");
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.IDENTIFIER, "ev1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(okResponse(result));

        assertEquals(result, service.publishEvent(eventMap, "token1"));
    }

    @Test
    void publishEvent_nullReadData_returnsNull() {
        Map<String, Object> eventMap = new HashMap<>();
        eventMap.put(Constants.IDENTIFIER, "ev1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(null);

        assertNull(service.publishEvent(eventMap, "token1"));
    }

    @Test
    void publishEvent_exceptionThrown_returnsNull() {
        Map<String, Object> eventMap = new HashMap<>();
        eventMap.put(Constants.IDENTIFIER, "ev1");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenThrow(new RuntimeException("boom"));

        assertNull(service.publishEvent(eventMap, "token1"));
    }

    // ---------- compositeSearchForEvent ----------

    @Test
    void compositeSearchForEvent_success_returnsResult() {
        Map<String, Object> filters = new HashMap<>();
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.COUNT, 1);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(okResponse(result));

        assertEquals(result, service.compositeSearchForEvent(filters, "token1"));
    }

    @Test
    void compositeSearchForEvent_nullResponse_returnsNull() {
        Map<String, Object> filters = new HashMap<>();
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(null);

        assertNull(service.compositeSearchForEvent(filters, "token1"));
    }

    @Test
    void compositeSearchForEvent_nonOkResponseCode_returnsNull() {
        Map<String, Object> filters = new HashMap<>();
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESPONSE_CODE, "SERVER_ERROR");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(readData);

        assertNull(service.compositeSearchForEvent(filters, "token1"));
    }

    // ---------- updateEvent ----------

    @Test
    void updateEvent_success_returnsResult() {
        Map<String, Object> eventMap = new HashMap<>();
        eventMap.put(Constants.IDENTIFIER, "ev1");
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.IDENTIFIER, "ev1");
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESPONSE_CODE, "OK");
        readData.put(Constants.RESULT, result);
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(readData);

        assertEquals(result, service.updateEvent(eventMap, "token1"));
    }

    @Test
    void updateEvent_emptyResult_returnsNull() {
        Map<String, Object> eventMap = new HashMap<>();
        eventMap.put(Constants.IDENTIFIER, "ev1");
        Map<String, Object> readData = new HashMap<>();
        readData.put(Constants.RESPONSE_CODE, "OK");
        readData.put(Constants.RESULT, new HashMap<>());
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(readData);

        assertNull(service.updateEvent(eventMap, "token1"));
    }

    @Test
    void updateEvent_exceptionThrown_returnsNull() {
        Map<String, Object> eventMap = new HashMap<>();
        eventMap.put(Constants.IDENTIFIER, "ev1");
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), any(), anyMap()))
                .thenThrow(new RuntimeException("boom"));

        assertNull(service.updateEvent(eventMap, "token1"));
    }
}
