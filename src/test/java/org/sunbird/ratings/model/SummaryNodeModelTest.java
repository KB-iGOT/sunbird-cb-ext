package org.sunbird.ratings.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class SummaryNodeModelTest {

    @Test
    void noArgsConstructor_fieldsAreNullByDefault() {
        SummaryNodeModel model = new SummaryNodeModel();

        assertNull(model.getObjectType());
        assertNull(model.getUser_id());
        assertNull(model.getDate());
        assertNull(model.getRating());
        assertNull(model.getReview());
    }

    @Test
    void allArgsConstructor_setsAllFields() {
        SummaryNodeModel model = new SummaryNodeModel("Course", "user1", "2024-01-01", 4.5, "Great course");

        assertEquals("Course", model.getObjectType());
        assertEquals("user1", model.getUser_id());
        assertEquals("2024-01-01", model.getDate());
        assertEquals(4.5, model.getRating());
        assertEquals("Great course", model.getReview());
    }

    @Test
    void settersUpdateFieldValues() {
        SummaryNodeModel model = new SummaryNodeModel();

        model.setObjectType("Event");
        model.setUser_id("user2");
        model.setDate("2024-02-02");
        model.setRating(3.0);
        model.setReview("Average event");

        assertEquals("Event", model.getObjectType());
        assertEquals("user2", model.getUser_id());
        assertEquals("2024-02-02", model.getDate());
        assertEquals(3.0, model.getRating());
        assertEquals("Average event", model.getReview());
    }
}
