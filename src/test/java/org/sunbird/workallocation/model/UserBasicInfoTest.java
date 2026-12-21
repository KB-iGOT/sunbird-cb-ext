package org.sunbird.workallocation.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class UserBasicInfoTest {

    @Test
    void testGettersAndSetters() {
        UserBasicInfo info = new UserBasicInfo();
        info.setWid("wid-1");
        info.setDepartment_name("IT");
        info.setLast_name("Doe");
        info.setFirst_name("John");
        info.setEmail("john.doe@example.com");
        info.setDesignation("Engineer");

        assertEquals("wid-1", info.getWid());
        assertEquals("IT", info.getDepartment_name());
        assertEquals("Doe", info.getLast_name());
        assertEquals("John", info.getFirst_name());
        assertEquals("john.doe@example.com", info.getEmail());
        assertEquals("Engineer", info.getDesignation());
    }
}
