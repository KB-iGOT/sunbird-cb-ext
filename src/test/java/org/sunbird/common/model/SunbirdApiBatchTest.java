package org.sunbird.common.model;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SunbirdApiBatchTest {

    @Test
    void testGettersAndSetters() {
        SunbirdApiBatch batch = new SunbirdApiBatch();
        List<String> createdFor = Arrays.asList("createdFor1", "createdFor2");

        batch.setCreatedFor(createdFor);
        batch.setIdentifier("identifier1");
        batch.setEndDate("2024-12-31");
        batch.setName("batchName");
        batch.setBatchId("batchId1");
        batch.setEnrollmentType("open");
        batch.setEnrollmentEndDate("2024-06-30");
        batch.setStartDate("2024-01-01");
        batch.setStatus(1);

        assertEquals(createdFor, batch.getCreatedFor());
        assertEquals("identifier1", batch.getIdentifier());
        assertEquals("2024-12-31", batch.getEndDate());
        assertEquals("batchName", batch.getName());
        assertEquals("batchId1", batch.getBatchId());
        assertEquals("open", batch.getEnrollmentType());
        assertEquals("2024-06-30", batch.getEnrollmentEndDate());
        assertEquals("2024-01-01", batch.getStartDate());
        assertEquals(1, batch.getStatus());
    }
}
