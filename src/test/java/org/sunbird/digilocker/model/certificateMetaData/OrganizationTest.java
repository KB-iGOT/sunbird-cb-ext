package org.sunbird.digilocker.model.certificateMetaData;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class OrganizationTest {

    @Test
    void testDefaultConstructorValues() {
        Organization organization = new Organization();

        assertEquals("iGOT", organization.getName());
        assertEquals("", organization.getTin());
        assertEquals("", organization.getUid());
        assertEquals("CG", organization.getType());
        assertEquals("", organization.getCode());
        assertNotNull(organization.getAddress());
    }

    @Test
    void testSettersAndGetters() {
        Organization organization = new Organization();
        Address address = new Address();

        organization.setName("OrgName");
        organization.setCode("CODE1");
        organization.setTin("TIN1");
        organization.setUid("UID1");
        organization.setType("TYPE1");
        organization.setAddress(address);

        assertEquals("OrgName", organization.getName());
        assertEquals("CODE1", organization.getCode());
        assertEquals("TIN1", organization.getTin());
        assertEquals("UID1", organization.getUid());
        assertEquals("TYPE1", organization.getType());
        assertEquals(address, organization.getAddress());
    }
}
