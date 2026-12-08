package org.sunbird.programcoordinator.entity;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class ProgramCoordinatorIdTest {

    @Test
    void testNoArgsConstructorAndSetters() {
        UUID userId = UUID.randomUUID();

        ProgramCoordinatorId id = new ProgramCoordinatorId();
        id.setProgramId("program-1");
        id.setUserId(userId);

        assertEquals("program-1", id.getProgramId());
        assertEquals(userId, id.getUserId());
    }

    @Test
    void testAllArgsConstructor() {
        UUID userId = UUID.randomUUID();

        ProgramCoordinatorId id = new ProgramCoordinatorId("program-2", userId);

        assertEquals("program-2", id.getProgramId());
        assertEquals(userId, id.getUserId());
    }

    @Test
    void testEqualsAndHashCode() {
        UUID userId = UUID.randomUUID();
        ProgramCoordinatorId one = new ProgramCoordinatorId("program-1", userId);
        ProgramCoordinatorId two = new ProgramCoordinatorId("program-1", userId);
        ProgramCoordinatorId different = new ProgramCoordinatorId("program-2", UUID.randomUUID());

        assertEquals(one, two);
        assertEquals(one.hashCode(), two.hashCode());
        assertNotEquals(one, different);
        assertNotEquals(one, null);
        assertNotEquals(one, new Object());
        assertEquals(one, one);
    }
}
