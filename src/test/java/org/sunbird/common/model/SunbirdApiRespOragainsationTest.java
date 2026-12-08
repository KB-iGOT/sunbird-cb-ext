package org.sunbird.common.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

class SunbirdApiRespOragainsationTest {

    @Test
    void testGettersAndSetters() {
        SunbirdApiRespOragainsation org = new SunbirdApiRespOragainsation();
        List<String> roles = Arrays.asList("ADMIN", "USER");

        org.setOrganisationId("org1");
        org.setRoles(roles);
        org.setUserId("user1");
        org.setParentOrgId("parentOrg1");
        org.setId("id1");

        assertEquals("org1", org.getOrganisationId());
        assertEquals(roles, org.getRoles());
        assertEquals("user1", org.getUserId());
        assertEquals("parentOrg1", org.getParentOrgId());
        assertEquals("id1", org.getId());
    }
}
