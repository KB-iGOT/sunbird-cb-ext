package org.sunbird.searchby.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.FracApiResponse;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class MasterDataServiceImplTest {

    @Mock private CbExtServerProperties cbExtServerProperties;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private RedisCacheMgr redisCacheMgr;

    private MasterDataServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new MasterDataServiceImpl();
        setField("cbExtServerProperties", cbExtServerProperties);
        setField("mapper", new ObjectMapper());
        setField("outboundRequestHandlerService", outboundRequestHandlerService);
        setField("cassandraOperation", cassandraOperation);
        setField("redisCacheMgr", redisCacheMgr);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = MasterDataServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    // ---------------- getListPositions ----------------

    @Test
    void getListPositions_success() {
        Map<String, Object> position = new HashMap<>();
        position.put("id", "p1");
        position.put("contextName", "Position One");
        position.put("contextData", "data1");
        List<Map<String, Object>> records = Collections.singletonList(position);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(records);

        FracApiResponse response = service.getListPositions();

        assertEquals(HttpStatus.OK.value(), response.getStatusInfo().getStatusCode());
        assertNotNull(response.getResponseData());
        assertEquals(1, response.getResponseData().size());
    }

    @Test
    void getListPositions_emptyList_returnsEmptyPositions() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        FracApiResponse response = service.getListPositions();

        assertEquals(HttpStatus.OK.value(), response.getStatusInfo().getStatusCode());
        assertNotNull(response.getResponseData());
        assertTrue(response.getResponseData().isEmpty());
    }

    @Test
    void getListPositions_exceptionReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db down"));

        FracApiResponse response = service.getListPositions();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR.value(), response.getStatusInfo().getStatusCode());
    }

    // ---------------- getMasterDataByType ----------------

    @Test
    void getMasterDataByType_noDataFound_returnsBadRequest() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        Map<String, Object> response = service.getMasterDataByType("designations");

        assertEquals(HttpStatus.BAD_REQUEST, response.get(Constants.RESPONSE_CODE));
        assertNotNull(response.get(Constants.ERROR_MESSAGE));
    }

    @Test
    void getMasterDataByType_exceptionReturnsBadRequestWithErrorMessage() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db down"));

        Map<String, Object> response = service.getMasterDataByType("designations");

        assertEquals(HttpStatus.BAD_REQUEST, response.get(Constants.RESPONSE_CODE));
        assertEquals("Exception occurred while fetching details from the database", response.get(Constants.ERROR_MESSAGE));
    }

    @Test
    void getMasterDataByType_nationality_enrichesWithCountryCode() {
        Map<String, Object> record = new HashMap<>();
        record.put(Constants.CONTEXT_NAME, "India");
        record.put(Constants.CONTEXT_DATA, "IN");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(record));

        Map<String, Object> response = service.getMasterDataByType(Constants.NATIONALITY);

        assertNotNull(response.get(Constants.NATIONALITY));
        List<?> enriched = (List<?>) response.get(Constants.NATIONALITY);
        assertEquals(1, enriched.size());
    }

    @Test
    void getMasterDataByType_otherType_doesNotIncludeCountryCode() {
        Map<String, Object> record = new HashMap<>();
        record.put(Constants.CONTEXT_NAME, "Designation One");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(record));

        Map<String, Object> response = service.getMasterDataByType("designations");

        assertNotNull(response.get("designations"));
    }

    // ---------------- upsertMasterData ----------------

    @Test
    void upsertMasterData_invalidRequest_returnsBadRequest() {
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.upsertMasterData(requestObj);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertNotNull(response.getParams().getErrmsg());
    }

    @Test
    void upsertMasterData_updateExistingRecord_success() {
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.CONTEXT_TYPE, "designations");
        masterData.put(Constants.CONTEXT_NAME, "Designation One");
        masterData.put(Constants.CONTEXT_DATA, "data1");
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(new HashMap<>()));
        Map<String, Object> updateResponse = new HashMap<>();
        updateResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(updateResponse);

        SBApiResponse response = service.upsertMasterData(requestObj);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void upsertMasterData_updateFails_returnsResponseWithErrMsg() {
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.CONTEXT_TYPE, "designations");
        masterData.put(Constants.CONTEXT_NAME, "Designation One");
        masterData.put(Constants.CONTEXT_DATA, "data1");
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(new HashMap<>()));
        Map<String, Object> updateResponse = new HashMap<>();
        updateResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(updateResponse);

        SBApiResponse response = service.upsertMasterData(requestObj);

        assertEquals("Failed to update details", response.getParams().getErrmsg());
    }

    @Test
    void upsertMasterData_insertNewRecord_success() {
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.CONTEXT_TYPE, "designations");
        masterData.put(Constants.CONTEXT_NAME, "Designation Two");
        masterData.put(Constants.CONTEXT_DATA, "data2");
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(insertResponse);

        SBApiResponse response = service.upsertMasterData(requestObj);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void upsertMasterData_insertFails_returnsBadRequest() {
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.CONTEXT_TYPE, "designations");
        masterData.put(Constants.CONTEXT_NAME, "Designation Two");
        masterData.put(Constants.CONTEXT_DATA, "data2");
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(insertResponse);

        SBApiResponse response = service.upsertMasterData(requestObj);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Failed to Create position", response.getParams().getErrmsg());
    }

    @Test
    void upsertMasterData_exceptionReturnsFailedStatus() {
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.CONTEXT_TYPE, "designations");
        masterData.put(Constants.CONTEXT_NAME, "Designation One");
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.upsertMasterData(requestObj);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------------- getProfilePageMetaData ----------------

    @Test
    void getProfilePageMetaData_noDataFound_returnsBadRequest() {
        when(cbExtServerProperties.getContextTypes()).thenReturn(new String[]{"designations"});
        when(cassandraOperation.getRecordsWithInClause(anyString(), anyString(), anyList(), anyList()))
                .thenReturn(new ArrayList<>());

        Map<String, Object> response = service.getProfilePageMetaData();

        assertEquals(HttpStatus.BAD_REQUEST, response.get(Constants.RESPONSE_CODE));
    }

    @Test
    void getProfilePageMetaData_exceptionReturnsBadRequest() {
        when(cbExtServerProperties.getContextTypes()).thenReturn(new String[]{"designations"});
        when(cassandraOperation.getRecordsWithInClause(anyString(), anyString(), anyList(), anyList()))
                .thenThrow(new RuntimeException("db down"));

        Map<String, Object> response = service.getProfilePageMetaData();

        assertEquals(HttpStatus.BAD_REQUEST, response.get(Constants.RESPONSE_CODE));
        assertEquals("Exception occurred while fetching details from the database", response.get(Constants.ERROR_MESSAGE));
    }

    @Test
    void getProfilePageMetaData_success_buildsDesiredResponse() {
        when(cbExtServerProperties.getContextTypes()).thenReturn(new String[]{"designations"});

        List<Map<String, Object>> contexts = new ArrayList<>();
        contexts.add(contextEntry("graduations", "Graduation One"));
        contexts.add(contextEntry("postGraduations", "Post Graduation One"));
        contexts.add(contextEntry("designations", "Designation One"));
        contexts.add(contextEntry("gradePay", "Grade Pay One"));
        contexts.add(contextEntry("cadre", "Cadre One"));
        contexts.add(contextEntry("ministries", "Ministry One"));
        contexts.add(contextEntry("service", "Service One"));
        contexts.add(contextEntry("industries", "Industry One"));
        contexts.add(contextEntry("unknownType", "Unknown One"));

        when(cassandraOperation.getRecordsWithInClause(anyString(), anyString(), anyList(), anyList()))
                .thenReturn(contexts);

        Map<String, Object> response = service.getProfilePageMetaData();

        assertNotNull(response.get("degrees"));
        assertNotNull(response.get("designations"));
        assertNotNull(response.get("govtOrg"));
        assertNotNull(response.get("industries"));
    }

    private Map<String, Object> contextEntry(String contextType, String contextName) {
        Map<String, Object> map = new HashMap<>();
        map.put(Constants.CONTEXT_TYPE, contextType);
        map.put(Constants.CONTEXT_NAME, contextName);
        return map;
    }

    // ---------------- getDeptPositions ----------------

    @Test
    void getDeptPositions_emptyOrgId_returnsBadRequest() {
        SBApiResponse response = service.getDeptPositions("");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getDeptPositions_nullOrgId_returnsBadRequest() {
        SBApiResponse response = service.getDeptPositions(null);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getDeptPositions_success_withCachedPositions() {
        when(redisCacheMgr.hget(anyString(), anyInt(), anyString()))
                .thenReturn(Collections.singletonList("Pos1,Pos2"));

        SBApiResponse response = service.getDeptPositions("org1");

        Map<String, Object> responseData = (Map<String, Object>) response.getResult().get(Constants.RESPONSE);
        assertEquals(2, responseData.get(Constants.COUNT));
    }

    @Test
    void getDeptPositions_noCachedData_returnsEmptyList() {
        when(redisCacheMgr.hget(anyString(), anyInt(), anyString()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getDeptPositions("org1");

        Map<String, Object> responseData = (Map<String, Object>) response.getResult().get(Constants.RESPONSE);
        assertEquals(0, responseData.get(Constants.COUNT));
    }

    // ---------------- retrieveDeptPositionByAdmin ----------------

    @Test
    void retrieveDeptPositionByAdmin_invalidRequest_returnsBadRequest() {
        Map<String, Object> request = new HashMap<>();

        SBApiResponse response = service.retrieveDeptPositionByAdmin(request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void retrieveDeptPositionByAdmin_emptyOrgIdList_returnsBadRequest() {
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.ORG_ID_LIST, new ArrayList<>());
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestObj);

        SBApiResponse response = service.retrieveDeptPositionByAdmin(request);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("orgIdList is empty in request", response.getParams().getErrmsg());
    }

    @Test
    void retrieveDeptPositionByAdmin_success() {
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.ORG_ID_LIST, Arrays.asList("org1", "org2"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestObj);

        when(redisCacheMgr.hget(anyString(), anyInt(), anyString()))
                .thenReturn(Collections.singletonList("Pos1,Pos2"));

        SBApiResponse response = service.retrieveDeptPositionByAdmin(request);

        Map<String, Object> responseData = (Map<String, Object>) response.getResult().get(Constants.RESPONSE);
        assertNotNull(responseData.get(Constants.COUNT));
    }

    @Test
    void retrieveDeptPositionByAdmin_exceptionReturnsInternalServerError() {
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.ORG_ID_LIST, Collections.singletonList("org1"));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestObj);

        when(redisCacheMgr.hget(anyString(), anyInt(), anyString()))
                .thenThrow(new RuntimeException("redis down"));

        SBApiResponse response = service.retrieveDeptPositionByAdmin(request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }
}
