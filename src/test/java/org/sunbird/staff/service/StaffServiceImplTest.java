package org.sunbird.staff.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;
import org.sunbird.staff.model.StaffAuditInfo;
import org.sunbird.staff.model.StaffInfo;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class StaffServiceImplTest {

    @Mock
    private CassandraOperation cassandraOperation;

    private StaffServiceImpl staffService;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        staffService = new StaffServiceImpl(cassandraOperation);
    }

    private StaffInfo buildValidStaffInfo() {
        StaffInfo staffInfo = new StaffInfo();
        staffInfo.setOrgId("org1");
        staffInfo.setPosition("Manager");
        staffInfo.setTotalPositionsFilled(2);
        staffInfo.setTotalPositionsVacant(1);
        return staffInfo;
    }

    private Map<String, Object> staffInfoAsMap(StaffInfo info) {
        Map<String, Object> map = new HashMap<>();
        map.put(Constants.ORG_ID, info.getOrgId());
        map.put(Constants.ID, info.getId() != null ? info.getId() : "id-1");
        map.put(Constants.POSITION, info.getPosition());
        map.put(Constants.TOTAL_POSITION_FILLED, info.getTotalPositionsFilled());
        map.put(Constants.TOTAL_POSITION_VACANT, info.getTotalPositionsVacant());
        return map;
    }

    // ---------- submitStaffDetails ----------

    @Test
    void submitStaffDetails_success() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        StaffInfo data = buildValidStaffInfo();
        SBApiResponse response = staffService.submitStaffDetails(data, "user1");

        assertEquals(HttpStatus.CREATED, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        assertNotNull(data.getId());
        verify(cassandraOperation, org.mockito.Mockito.times(2)).insertRecord(anyString(), anyString(), anyMap());
    }

    @Test
    void submitStaffDetails_invalidDataReturnsInternalServerError() throws Exception {
        StaffInfo data = new StaffInfo();
        // orgId, position, filled, vacant all missing -> validateAddStaffInfo throws

        SBApiResponse response = staffService.submitStaffDetails(data, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertNotNull(response.getParams().getErrmsg());
    }

    @Test
    void submitStaffDetails_positionAlreadyExistsReturnsBadRequest() throws Exception {
        Map<String, Object> existing = staffInfoAsMap(buildValidStaffInfo());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(existing));

        StaffInfo data = buildValidStaffInfo();
        SBApiResponse response = staffService.submitStaffDetails(data, "user1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertNotNull(response.getParams().getErrmsg());
    }

    @Test
    void submitStaffDetails_exceptionDuringInsertReturnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        StaffInfo data = buildValidStaffInfo();
        SBApiResponse response = staffService.submitStaffDetails(data, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- updateStaffDetails ----------

    @Test
    void updateStaffDetails_success() throws Exception {
        StaffInfo existing = buildValidStaffInfo();
        existing.setId("id-1");
        Map<String, Object> existingMap = staffInfoAsMap(existing);

        // First call: lookup by id. Second call: lookup by position (no clash).
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(existingMap))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        StaffInfo update = new StaffInfo();
        update.setOrgId("org1");
        update.setId("id-1");
        update.setPosition("Lead");
        update.setTotalPositionsFilled(3);
        update.setTotalPositionsVacant(0);

        SBApiResponse response = staffService.updateStaffDetails(update, "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void updateStaffDetails_invalidDataReturnsInternalServerError() throws Exception {
        StaffInfo update = new StaffInfo();
        // orgId, id, position, filled, vacant all missing -> validateUpdateStaffInfo throws

        SBApiResponse response = staffService.updateStaffDetails(update, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void updateStaffDetails_notFoundReturnsBadRequest() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        StaffInfo update = new StaffInfo();
        update.setOrgId("org1");
        update.setId("missing-id");
        update.setPosition("Lead");
        update.setTotalPositionsFilled(1);
        update.setTotalPositionsVacant(1);

        SBApiResponse response = staffService.updateStaffDetails(update, "user1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateStaffDetails_positionConflictWithAnotherRecordReturnsBadRequest() throws Exception {
        StaffInfo existing = buildValidStaffInfo();
        existing.setId("id-1");
        Map<String, Object> existingMap = staffInfoAsMap(existing);

        StaffInfo otherRecord = buildValidStaffInfo();
        otherRecord.setId("id-2");
        otherRecord.setPosition("Lead");
        Map<String, Object> otherMap = staffInfoAsMap(otherRecord);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(existingMap))
                .thenReturn(Collections.singletonList(otherMap));

        StaffInfo update = new StaffInfo();
        update.setOrgId("org1");
        update.setId("id-1");
        update.setPosition("Lead");

        SBApiResponse response = staffService.updateStaffDetails(update, "user1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateStaffDetails_exceptionReturnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db error"));

        StaffInfo update = new StaffInfo();
        update.setOrgId("org1");
        update.setId("id-1");
        update.setPosition("Lead");
        update.setTotalPositionsFilled(1);
        update.setTotalPositionsVacant(1);

        SBApiResponse response = staffService.updateStaffDetails(update, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void updateStaffDetails_onlyPositionMissing_removesPositionErrorAndSucceeds() throws Exception {
        StaffInfo existing = buildValidStaffInfo();
        existing.setId("id-1");
        Map<String, Object> existingMap = staffInfoAsMap(existing);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(existingMap));
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        StaffInfo update = new StaffInfo();
        update.setOrgId("org1");
        update.setId("id-1");
        update.setTotalPositionsFilled(3);
        update.setTotalPositionsVacant(0);

        SBApiResponse response = staffService.updateStaffDetails(update, "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void updateStaffDetails_onlyFilledMissing_removesFilledErrorAndSucceeds() throws Exception {
        StaffInfo existing = buildValidStaffInfo();
        existing.setId("id-1");
        Map<String, Object> existingMap = staffInfoAsMap(existing);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(existingMap))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        StaffInfo update = new StaffInfo();
        update.setOrgId("org1");
        update.setId("id-1");
        update.setPosition("Lead");
        update.setTotalPositionsVacant(0);

        SBApiResponse response = staffService.updateStaffDetails(update, "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void updateStaffDetails_onlyVacantMissing_removesVacantErrorAndSucceeds() throws Exception {
        StaffInfo existing = buildValidStaffInfo();
        existing.setId("id-1");
        Map<String, Object> existingMap = staffInfoAsMap(existing);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(existingMap))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        StaffInfo update = new StaffInfo();
        update.setOrgId("org1");
        update.setId("id-1");
        update.setPosition("Lead");
        update.setTotalPositionsFilled(2);

        SBApiResponse response = staffService.updateStaffDetails(update, "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ---------- getStaffDetails ----------

    @Test
    void getStaffDetails_success() throws Exception {
        Map<String, Object> existingMap = staffInfoAsMap(buildValidStaffInfo());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(existingMap));

        SBApiResponse response = staffService.getStaffDetails("org1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void getStaffDetails_emptyReturnsBadRequest() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = staffService.getStaffDetails("org1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------- deleteStaffDetails ----------

    @Test
    void deleteStaffDetails_success() throws Exception {
        Map<String, Object> existingMap = staffInfoAsMap(buildValidStaffInfo());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(existingMap));

        SBApiResponse response = staffService.deleteStaffDetails("org1", "id-1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation).deleteRecord(anyString(), anyString(), anyMap());
    }

    @Test
    void deleteStaffDetails_notFoundReturnsBadRequest() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = staffService.deleteStaffDetails("org1", "missing-id");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void deleteStaffDetails_exceptionReturnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db error"));

        SBApiResponse response = staffService.deleteStaffDetails("org1", "id-1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- getStaffAudit ----------

    @Test
    void getStaffAudit_success() throws Exception {
        Map<String, Object> auditRecord = new HashMap<>();
        auditRecord.put(Constants.TRANSACTION_DETAILS, "{\"orgId\":\"org1\",\"position\":\"Manager\"}");
        auditRecord.put(Constants.CREATED_BY, "user1");
        auditRecord.put(Constants.CREATED_DATE, "2024-01-01");
        auditRecord.put(Constants.UPDATED_BY, "");
        auditRecord.put(Constants.UPDATED_DATE, "");

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(auditRecord));

        SBApiResponse response = staffService.getStaffAudit("org1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<StaffAuditInfo> data = (List<StaffAuditInfo>) response.get(Constants.DATA);
        assertEquals(1, data.size());
        assertEquals("user1", data.get(0).getCreatedBy());
    }

    @Test
    void getStaffAudit_emptyReturnsBadRequest() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = staffService.getStaffAudit("org1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }
}
