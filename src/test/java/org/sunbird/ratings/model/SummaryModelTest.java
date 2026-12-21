package org.sunbird.ratings.model;

import org.junit.jupiter.api.Test;

import java.sql.Timestamp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class SummaryModelTest {

    @Test
    void allArgsConstructor_setsAllFields() {
        SummaryModel model = new SummaryModel("activity1", "Course", 1f, 2f, 3f, 4f, 5f, 15f, 45f, "reviews-json");

        assertEquals("activity1", model.getActivityId());
        assertEquals("Course", model.getActivityType());
        assertEquals(1f, model.getTotalcount1stars());
        assertEquals(2f, model.getTotalcount2stars());
        assertEquals(3f, model.getTotalcount3stars());
        assertEquals(4f, model.getTotalcount4stars());
        assertEquals(5f, model.getTotalcount5stars());
        assertEquals(15f, model.getTotal_number_of_ratings());
        assertEquals(45f, model.getSum_of_total_ratings());
        assertEquals("reviews-json", model.getLatest50Reviews());
    }

    @Test
    void noArgsConstructor_fieldsAreNullByDefault() {
        SummaryModel model = new SummaryModel();

        assertNull(model.getActivityId());
        assertNull(model.getActivityType());
        assertNull(model.getTotalcount1stars());
        assertNull(model.getLatest50Reviews());
    }

    @Test
    void settersUpdateFieldValues() {
        SummaryModel model = new SummaryModel();

        model.setActivityId("activity2");
        model.setActivityType("Event");
        model.setTotalcount1stars(10f);
        model.setTotalcount2stars(20f);
        model.setTotalcount3stars(30f);
        model.setTotalcount4stars(40f);
        model.setTotalcount5stars(50f);
        model.setTotal_number_of_ratings(150f);
        model.setSum_of_total_ratings(450f);
        model.setLatest50Reviews("updated-reviews");

        assertEquals("activity2", model.getActivityId());
        assertEquals("Event", model.getActivityType());
        assertEquals(10f, model.getTotalcount1stars());
        assertEquals(20f, model.getTotalcount2stars());
        assertEquals(30f, model.getTotalcount3stars());
        assertEquals(40f, model.getTotalcount4stars());
        assertEquals(50f, model.getTotalcount5stars());
        assertEquals(150f, model.getTotal_number_of_ratings());
        assertEquals(450f, model.getSum_of_total_ratings());
        assertEquals("updated-reviews", model.getLatest50Reviews());
    }

    @Test
    void latestReviews_constructorAndGetters_returnSuppliedValues() {
        Timestamp date = new Timestamp(System.currentTimeMillis());
        SummaryModel.LatestReviews review = new SummaryModel.LatestReviews(
                "Course", "user1", date, 4.5f, "Great course", "John");

        assertEquals("Course", review.getObjectType());
        assertEquals("user1", review.getUser_id());
        assertEquals(date, review.getDate());
        assertEquals(4.5f, review.getRating());
        assertEquals("Great course", review.getReview());
        assertEquals("John", review.getFirstName());
    }

    @Test
    void latestReviews_setters_updateFieldValues() {
        Timestamp originalDate = new Timestamp(System.currentTimeMillis());
        SummaryModel.LatestReviews review = new SummaryModel.LatestReviews(
                "Course", "user1", originalDate, 4.5f, "Great course", "John");

        Timestamp newDate = new Timestamp(originalDate.getTime() + 1000);
        review.setObjectType("Event");
        review.setUser_id("user2");
        review.setDate(newDate);
        review.setRating(3.0f);
        review.setReview("Average event");
        review.setFirstName("Jane");

        assertEquals("Event", review.getObjectType());
        assertEquals("user2", review.getUser_id());
        assertEquals(newDate, review.getDate());
        assertEquals(3.0f, review.getRating());
        assertEquals("Average event", review.getReview());
        assertEquals("Jane", review.getFirstName());
    }
}
