package org.sunbird.telemetry.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class PdataTest {

    @Test
    void noArgsConstructorLeavesFieldsNull() {
        Pdata pdata = new Pdata();
        assertNull(pdata.getId());
        assertNull(pdata.getPid());
        assertNull(pdata.getVer());
    }

    @Test
    void allArgsConstructorSetsAllFields() {
        Pdata pdata = new Pdata("id1", "pid1", "1.0");
        assertEquals("id1", pdata.getId());
        assertEquals("pid1", pdata.getPid());
        assertEquals("1.0", pdata.getVer());
    }

    @Test
    void settersUpdateFieldValues() {
        Pdata pdata = new Pdata();
        pdata.setId("newId");
        pdata.setPid("newPid");
        pdata.setVer("2.0");
        assertEquals("newId", pdata.getId());
        assertEquals("newPid", pdata.getPid());
        assertEquals("2.0", pdata.getVer());
    }
}
