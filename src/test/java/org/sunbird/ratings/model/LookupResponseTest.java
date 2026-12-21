package org.sunbird.ratings.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class LookupResponseTest {

    @Test
    void constructorSetsAllFieldsCorrectly() {
        LookupResponse response = new LookupResponse("activity1", "good product", "4.5", 1234567890L,
                "uuid-1", "course", "user1", "John");

        assertEquals("activity1", response.getActivityId());
        assertEquals("good product", response.getReview());
        assertEquals("4.5", response.getRating());
        assertEquals(1234567890L, response.getUpdatedon());
        assertEquals("uuid-1", response.getUpdatedOnUUID());
        assertEquals("course", response.getActivityType());
        assertEquals("user1", response.getUserId());
        assertEquals("John", response.getFirstName());
    }

    @Test
    void settersUpdateFieldValues() {
        LookupResponse response = new LookupResponse("activity1", "review", "3", 1L, "uuid", "type", "user", "name");

        response.setActivityId("activity2");
        response.setReview("new review");
        response.setRating("5");
        response.setUpdatedon(9999L);
        response.setUpdatedOnUUID("uuid-2");
        response.setActivityType("content");
        response.setUserId("user2");
        response.setFirstName("Jane");

        assertEquals("activity2", response.getActivityId());
        assertEquals("new review", response.getReview());
        assertEquals("5", response.getRating());
        assertEquals(9999L, response.getUpdatedon());
        assertEquals("uuid-2", response.getUpdatedOnUUID());
        assertEquals("content", response.getActivityType());
        assertEquals("user2", response.getUserId());
        assertEquals("Jane", response.getFirstName());
    }
}
