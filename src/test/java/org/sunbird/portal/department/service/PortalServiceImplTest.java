package org.sunbird.portal.department.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class PortalServiceImplTest {

    @Mock
    private CbExtServerProperties serverConfig;

    @Mock
    private CassandraOperation cassandraOperation;

    @Mock
    private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;

    private PortalServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new PortalServiceImpl();
        setField("serverConfig", serverConfig);
        setField("cassandraOperation", cassandraOperation);
        setField("outboundRequestHandlerService", outboundRequestHandlerService);

        when(serverConfig.getSbUrl()).thenReturn("http://sunbird");
        when(serverConfig.getSbOrgSearchPath()).thenReturn("/org/search");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = PortalServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private Map<String, Object> apiResponse(int count, List<Map<String, Object>> content) {
        Map<String, Object> responseMap = new HashMap<>();
        responseMap.put("count", count);
        responseMap.put("content", content);
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put("response", responseMap);
        Map<String, Object> apiRespMap = new HashMap<>();
        apiRespMap.put("result", resultMap);
        return apiRespMap;
    }

    private Map<String, Object> contentEntry(String channel, String id, Boolean isMdo, Boolean isCbp) {
        Map<String, Object> content = new HashMap<>();
        content.put("channel", channel);
        content.put("id", id);
        content.put("isMdo", isMdo);
        content.put("isCbp", isCbp);
        return content;
    }

    // ---------- getDeptNameList ----------

    @Test
    void getDeptNameList_returnsOnlyMdoOrCbpChannels() {
        List<Map<String, Object>> content = new ArrayList<>();
        content.add(contentEntry("org1", "id1", true, false));
        content.add(contentEntry("org2", "id2", false, true));
        content.add(contentEntry("org3", "id3", false, false));

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any()))
                .thenReturn(apiResponse(3, content));

        List<String> result = service.getDeptNameList();

        assertEquals(2, result.size());
        assertTrue(result.contains("org1"));
        assertTrue(result.contains("org2"));
    }

    @Test
    void getDeptNameList_noQualifyingEntries_returnsEmptyList() {
        List<Map<String, Object>> content = new ArrayList<>();
        content.add(contentEntry("org3", "id3", false, false));

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any()))
                .thenReturn(apiResponse(1, content));

        List<String> result = service.getDeptNameList();

        assertTrue(result.isEmpty());
    }

    @Test
    void getDeptNameList_exceptionIsCaught_returnsEmptyList() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any()))
                .thenThrow(new RuntimeException("downstream failure"));

        List<String> result = service.getDeptNameList();

        assertTrue(result.isEmpty());
    }

    @Test
    void getDeptNameList_paginatesAcrossMultipleBatches() {
        List<Map<String, Object>> batch1 = new ArrayList<>();
        batch1.add(contentEntry("org1", "id1", true, false));
        List<Map<String, Object>> batch2 = new ArrayList<>();
        batch2.add(contentEntry("org2", "id2", true, false));

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any()))
                .thenReturn(apiResponse(2, batch1))
                .thenReturn(apiResponse(2, batch2));

        List<String> result = service.getDeptNameList();

        assertEquals(2, result.size());
        assertTrue(result.contains("org1"));
        assertTrue(result.contains("org2"));
    }

    // ---------- getAllDept / searchDept ----------

    @Test
    void getAllDept_throwsUnsupportedOperationException() {
        assertThrows(UnsupportedOperationException.class, () -> service.getAllDept());
    }

    @Test
    void searchDept_throwsUnsupportedOperationException() {
        assertThrows(UnsupportedOperationException.class, () -> service.searchDept("deptA"));
    }

    // ---------- getDeptNameListByAdmin ----------

    @Test
    void getDeptNameListByAdmin_returnsChannelAndOrgIdForMdoOrCbp() {
        List<Map<String, Object>> content = new ArrayList<>();
        content.add(contentEntry("org1", "id1", true, false));
        content.add(contentEntry("org2", "id2", false, true));
        content.add(contentEntry("org3", "id3", false, false));

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any()))
                .thenReturn(apiResponse(3, content));

        List<Map<String, String>> result = service.getDeptNameListByAdmin();

        assertEquals(2, result.size());
        assertTrue(result.stream().anyMatch(m -> "org1".equals(m.get("channel")) && "id1".equals(m.get("orgId"))));
        assertTrue(result.stream().anyMatch(m -> "org2".equals(m.get("channel")) && "id2".equals(m.get("orgId"))));
    }

    @Test
    void getDeptNameListByAdmin_exceptionIsCaught_returnsEmptyList() {
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any()))
                .thenThrow(new RuntimeException("downstream failure"));

        List<Map<String, String>> result = service.getDeptNameListByAdmin();

        assertTrue(result.isEmpty());
    }

    @Test
    void getDeptNameListByAdmin_noQualifyingEntries_returnsEmptyList() {
        List<Map<String, Object>> content = new ArrayList<>();
        content.add(contentEntry("org3", "id3", false, false));

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any()))
                .thenReturn(apiResponse(1, content));

        List<Map<String, String>> result = service.getDeptNameListByAdmin();

        assertTrue(result.isEmpty());
    }
}
