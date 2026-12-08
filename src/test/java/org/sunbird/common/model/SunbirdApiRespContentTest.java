package org.sunbird.common.model;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SunbirdApiRespContentTest {

    @Test
    void testGettersAndSetters() {
        SunbirdApiRespContent content = new SunbirdApiRespContent();
        List<String> roles = Arrays.asList("role1", "role2");
        SunbirdApiRespOragainsation org = new SunbirdApiRespOragainsation();
        List<SunbirdApiRespOragainsation> organisations = Arrays.asList(org);

        content.setRootOrgName("rootOrgName");
        content.setChannel("channel");
        content.setId("id1");
        content.setIdentifier("identifier1");
        content.setRootOrgId("rootOrgId1");
        content.setFirstName("firstName");
        content.setDob("1990-01-01");
        content.setUserType("admin");
        content.setLastName("lastName");
        content.setGender("M");
        content.setRoles(roles);
        content.setCountryCode("91");
        content.setEmail("test@example.com");
        content.setUserName("userName1");
        content.setOrganisations(organisations);
        content.setIsMdo(true);
        content.setIsCbp(false);

        assertEquals("rootOrgName", content.getRootOrgName());
        assertEquals("channel", content.getChannel());
        assertEquals("id1", content.getId());
        assertEquals("identifier1", content.getIdentifier());
        assertEquals("rootOrgId1", content.getRootOrgId());
        assertEquals("firstName", content.getFirstName());
        assertEquals("1990-01-01", content.getDob());
        assertEquals("admin", content.getUserType());
        assertEquals("lastName", content.getLastName());
        assertEquals("M", content.getGender());
        assertEquals(roles, content.getRoles());
        assertEquals("91", content.getCountryCode());
        assertEquals("test@example.com", content.getEmail());
        assertEquals("userName1", content.getUserName());
        assertEquals(organisations, content.getOrganisations());
        assertEquals(true, content.getIsMdo());
        assertEquals(false, content.getIsCbp());
    }
}
