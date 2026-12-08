package org.sunbird.org.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class CustomeSelfRegistrationIdTest {

    @Test
    void testNoArgsConstructorAndSetters() {
        CustomeSelfRegistrationId entity = new CustomeSelfRegistrationId();
        entity.setOrgId("org-1");
        entity.setId("id-1");

        assertEquals("org-1", entity.getOrgId());
        assertEquals("id-1", entity.getId());
    }

    @Test
    void testAllArgsConstructor() {
        CustomeSelfRegistrationId entity = new CustomeSelfRegistrationId("org-2", "id-2");

        assertEquals("org-2", entity.getOrgId());
        assertEquals("id-2", entity.getId());
    }

    @Test
    void testEqualsAndHashCode() {
        CustomeSelfRegistrationId one = new CustomeSelfRegistrationId("org-1", "id-1");
        CustomeSelfRegistrationId two = new CustomeSelfRegistrationId("org-1", "id-1");
        CustomeSelfRegistrationId different = new CustomeSelfRegistrationId("org-2", "id-2");

        assertEquals(one, two);
        assertEquals(one.hashCode(), two.hashCode());
        assertNotEquals(one, different);
        assertNotEquals(one, null);
        assertNotEquals(one, new Object());
        assertEquals(one, one);
    }
}
