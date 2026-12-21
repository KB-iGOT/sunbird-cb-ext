package org.sunbird.workallocation.model;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RoleTest {

    @Test
    void gettersAndSetters_roundTripAllFields() {
        Role role = new Role();
        role.setType("ROLE");
        role.setId("role1");
        role.setName("Developer");
        role.setDescription("Builds software");
        role.setStatus("ACTIVE");
        role.setSource("source1");
        role.setAddedAt(1000L);
        role.setUpdatedAt(2000L);
        role.setUpdatedBy("user1");
        role.setArchivedAt(3000L);
        role.setArchived(true);

        List<ChildNode> childNodes = new ArrayList<>();
        ChildNode childNode = new ChildNode();
        childNode.setName("Activity1");
        childNodes.add(childNode);
        role.setChildNodes(childNodes);

        assertEquals("ROLE", role.getType());
        assertEquals("role1", role.getId());
        assertEquals("Developer", role.getName());
        assertEquals("Builds software", role.getDescription());
        assertEquals("ACTIVE", role.getStatus());
        assertEquals("source1", role.getSource());
        assertEquals(1000L, role.getAddedAt());
        assertEquals(2000L, role.getUpdatedAt());
        assertEquals("user1", role.getUpdatedBy());
        assertEquals(3000L, role.getArchivedAt());
        assertTrue(role.isArchived());
        assertEquals(childNodes, role.getChildNodes());
    }

    @Test
    void defaultState_fieldsAreNullOrZeroOrFalse() {
        Role role = new Role();

        assertNull(role.getType());
        assertNull(role.getId());
        assertNull(role.getName());
        assertNull(role.getDescription());
        assertNull(role.getStatus());
        assertNull(role.getSource());
        assertNull(role.getChildNodes());
        assertEquals(0L, role.getAddedAt());
        assertEquals(0L, role.getUpdatedAt());
        assertNull(role.getUpdatedBy());
        assertEquals(0L, role.getArchivedAt());
        assertFalse(role.isArchived());
    }

    // ---------- getFracRequest ----------

    @Test
    void getFracRequest_withChildArgument_buildsSingleChildWithSource() {
        Role role = new Role();
        role.setId("role1");
        role.setName("Developer");
        role.setDescription("Builds software");

        ChildNode child = new ChildNode();
        child.setName("ActivityX");
        child.setType("ACTIVITY");

        FracRequest req = role.getFracRequest("sourceA", child);

        assertEquals("Developer", req.getName());
        assertEquals("Builds software", req.getDescription());
        assertEquals("ROLE", req.getType());
        assertEquals("role1", req.getId());
        assertEquals(1, req.getChildren().size());
        ChildNode newChild = req.getChildren().get(0);
        assertEquals("ActivityX", newChild.getName());
        assertEquals("ACTIVITY", newChild.getType());
        assertEquals("sourceA", newChild.getSource());
    }

    @Test
    void getFracRequest_emptyId_setsIdToNull() {
        Role role = new Role();
        role.setId("");
        role.setName("Developer");

        FracRequest req = role.getFracRequest("sourceA", null);

        assertNull(req.getId());
    }

    @Test
    void getFracRequest_nullChildAndEmptyChildNodes_resultsInNoChildrenSet() {
        Role role = new Role();
        role.setId("role1");
        role.setName("Developer");
        role.setChildNodes(new ArrayList<>());

        FracRequest req = role.getFracRequest("sourceA", null);

        assertNull(req.getChildren());
    }

    @Test
    void getFracRequest_nullChildWithExistingChildNodes_mapsAllChildNodes() {
        Role role = new Role();
        role.setId("role1");
        role.setName("Developer");

        ChildNode cn1 = new ChildNode();
        cn1.setId("cn1");
        cn1.setName("Child1");
        cn1.setType("ACTIVITY");
        cn1.setDescription("desc1");
        cn1.setSubmittedFromEmail("from@example.com");
        cn1.setSubmittedFromId("fromId");
        cn1.setSubmittedFromName("fromName");
        cn1.setSubmittedToEmail("to@example.com");
        cn1.setSubmittedToId("toId");
        cn1.setSubmittedToName("toName");

        ChildNode cn2 = new ChildNode();
        // no id set, should still be mapped but without id copied
        cn2.setName("Child2");
        cn2.setType("ACTIVITY");

        role.setChildNodes(Arrays.asList(cn1, cn2));

        FracRequest req = role.getFracRequest("sourceA", null);

        assertEquals(2, req.getChildren().size());
        ChildNode mapped1 = req.getChildren().get(0);
        assertEquals("cn1", mapped1.getId());
        assertEquals("Child1", mapped1.getName());
        assertEquals("sourceA", mapped1.getSource());
        assertEquals("desc1", mapped1.getDescription());
        assertEquals("from@example.com", mapped1.getSubmittedFromEmail());
        assertEquals("fromId", mapped1.getSubmittedFromId());
        assertEquals("fromName", mapped1.getSubmittedFromName());
        assertEquals("to@example.com", mapped1.getSubmittedToEmail());
        assertEquals("toId", mapped1.getSubmittedToId());
        assertEquals("toName", mapped1.getSubmittedToName());

        ChildNode mapped2 = req.getChildren().get(1);
        assertNull(mapped2.getId());
        assertEquals("Child2", mapped2.getName());
    }
}
