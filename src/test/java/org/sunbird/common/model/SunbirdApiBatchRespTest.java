package org.sunbird.common.model;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class SunbirdApiBatchRespTest {

    @Test
    void testDefaultBatchAttributes() {
        SunbirdApiBatchResp resp = new SunbirdApiBatchResp();
        assertNotNull(resp.getBatchAttributes());
    }

    @Test
    void testSettersAndGetters() {
        SunbirdApiBatchResp resp = new SunbirdApiBatchResp();

        List<String> createdFor = new ArrayList<>();
        createdFor.add("org1");
        Map<String, Object> batchAttributes = new HashMap<>();
        batchAttributes.put("key1", "value1");

        resp.setCreatedFor(createdFor);
        resp.setEndDate("2024-01-01");
        resp.setName("batchName");
        resp.setBatchId("batchId1");
        resp.setEnrollmentType("open");
        resp.setEnrollmentEndDate("2024-02-01");
        resp.setStartDate("2023-12-01");
        resp.setStatus(1);
        resp.setBatchAttributes(batchAttributes);

        assertEquals(createdFor, resp.getCreatedFor());
        assertEquals("2024-01-01", resp.getEndDate());
        assertEquals("batchName", resp.getName());
        assertEquals("batchId1", resp.getBatchId());
        assertEquals("open", resp.getEnrollmentType());
        assertEquals("2024-02-01", resp.getEnrollmentEndDate());
        assertEquals("2023-12-01", resp.getStartDate());
        assertEquals(1, resp.getStatus());
        assertEquals(batchAttributes, resp.getBatchAttributes());
    }
}
