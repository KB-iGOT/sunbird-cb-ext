package org.sunbird.workallocation.model;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CompetencyDetailsTest {

    @Test
    void gettersAndSetters_roundTripAllFields() {
        CompetencyDetails details = new CompetencyDetails();
        details.setType("COMPETENCY");
        details.setId("comp1");
        details.setName("Java");
        details.setDescription("Java programming");
        details.setSource("source1");
        details.setStatus("ACTIVE");
        details.setLevel("L1");

        AdditionalProperties additionalProperties = new AdditionalProperties();
        additionalProperties.setCompetencyArea("Technical");
        additionalProperties.setCompetencyType("Core");
        details.setAdditionalProperties(additionalProperties);

        List<Child> children = new ArrayList<>();
        Child child = new Child();
        child.setName("Child1");
        children.add(child);
        details.setChildren(children);

        assertEquals("COMPETENCY", details.getType());
        assertEquals("comp1", details.getId());
        assertEquals("Java", details.getName());
        assertEquals("Java programming", details.getDescription());
        assertEquals("source1", details.getSource());
        assertEquals("ACTIVE", details.getStatus());
        assertEquals("L1", details.getLevel());
        assertEquals(additionalProperties, details.getAdditionalProperties());
        assertEquals(children, details.getChildren());
    }

    @Test
    void defaultState_fieldsAreNull() {
        CompetencyDetails details = new CompetencyDetails();

        assertNull(details.getType());
        assertNull(details.getId());
        assertNull(details.getName());
        assertNull(details.getDescription());
        assertNull(details.getSource());
        assertNull(details.getStatus());
        assertNull(details.getLevel());
        assertNull(details.getAdditionalProperties());
        assertNull(details.getChildren());
    }

    // ---------- equals / hashCode ----------

    @Test
    void equals_sameIdAndName_areEqual() {
        CompetencyDetails d1 = new CompetencyDetails();
        d1.setId("comp1");
        d1.setName("Java");

        CompetencyDetails d2 = new CompetencyDetails();
        d2.setId("comp1");
        d2.setName("Java");

        assertEquals(d1, d2);
        assertEquals(d1.hashCode(), d2.hashCode());
    }

    @Test
    void equals_differentId_areNotEqual() {
        CompetencyDetails d1 = new CompetencyDetails();
        d1.setId("comp1");
        d1.setName("Java");

        CompetencyDetails d2 = new CompetencyDetails();
        d2.setId("comp2");
        d2.setName("Java");

        assertNotEquals(d1, d2);
    }

    @Test
    void equals_sameInstance_isEqual() {
        CompetencyDetails d1 = new CompetencyDetails();
        d1.setId("comp1");

        assertEquals(d1, d1);
    }

    @Test
    void equals_null_isNotEqual() {
        CompetencyDetails d1 = new CompetencyDetails();
        assertNotEquals(null, d1);
    }

    @Test
    void equals_differentClass_isNotEqual() {
        CompetencyDetails d1 = new CompetencyDetails();
        assertNotEquals("some string", d1);
    }

    // ---------- getFracRequest ----------

    @Test
    void getFracRequest_withChildArgument_buildsSingleChildWithSourceAndLevel() {
        CompetencyDetails details = new CompetencyDetails();
        details.setId("comp1");
        details.setName("Java");
        details.setDescription("Java programming");
        AdditionalProperties additionalProperties = new AdditionalProperties();
        additionalProperties.setCompetencyArea("Technical");
        details.setAdditionalProperties(additionalProperties);

        Child child = new Child();
        child.setName("ChildX");
        child.setType("ACTIVITY");
        child.setLevel("L2");

        FracRequest req = details.getFracRequest("sourceA", child);

        assertEquals("Java", req.getName());
        assertEquals("COMPETENCY", req.getType());
        assertEquals("Java programming", req.getDescription());
        assertEquals("comp1", req.getId());
        assertEquals(additionalProperties, req.getAdditionalProperties());
        assertEquals(1, req.getChildren().size());
        ChildNode newChild = req.getChildren().get(0);
        assertEquals("ChildX", newChild.getName());
        assertEquals("ACTIVITY", newChild.getType());
        assertEquals("sourceA", newChild.getSource());
        assertEquals("L2", newChild.getLevel());
    }

    @Test
    void getFracRequest_emptyId_setsIdToNull() {
        CompetencyDetails details = new CompetencyDetails();
        details.setId("");
        details.setName("Java");

        FracRequest req = details.getFracRequest("sourceA", null);

        assertNull(req.getId());
    }

    @Test
    void getFracRequest_nullChildAndEmptyChildren_resultsInEmptyChildrenList() {
        CompetencyDetails details = new CompetencyDetails();
        details.setId("comp1");
        details.setName("Java");
        details.setChildren(new ArrayList<>());

        FracRequest req = details.getFracRequest("sourceA", null);

        assertTrue(req.getChildren().isEmpty());
    }

    @Test
    void getFracRequest_nullChildWithExistingChildren_mapsAllChildren() {
        CompetencyDetails details = new CompetencyDetails();
        details.setId("comp1");
        details.setName("Java");

        Child c1 = new Child();
        c1.setId("c1");
        c1.setName("Child1");
        c1.setType("ACTIVITY");
        c1.setDescription("desc1");
        c1.setLevel("L1");

        Child c2 = new Child();
        // no id set
        c2.setName("Child2");
        c2.setType("ACTIVITY");
        c2.setLevel("L2");

        details.setChildren(Arrays.asList(c1, c2));

        FracRequest req = details.getFracRequest("sourceA", null);

        assertEquals(2, req.getChildren().size());
        ChildNode mapped1 = req.getChildren().get(0);
        assertEquals("c1", mapped1.getId());
        assertEquals("Child1", mapped1.getName());
        assertEquals("sourceA", mapped1.getSource());
        assertEquals("desc1", mapped1.getDescription());
        assertEquals("L1", mapped1.getLevel());

        ChildNode mapped2 = req.getChildren().get(1);
        assertNull(mapped2.getId());
        assertEquals("Child2", mapped2.getName());
        assertEquals("L2", mapped2.getLevel());
    }

    @Test
    void getFracRequest_noChildArgumentAndNoChildrenField_resultsInEmptyChildrenList() {
        CompetencyDetails details = new CompetencyDetails();
        details.setId("comp1");
        details.setName("Java");

        FracRequest req = details.getFracRequest("sourceA", null);

        assertTrue(req.getChildren().isEmpty());
    }
}
