package org.sunbird.ratings.model;

import org.junit.jupiter.api.Test;

import java.sql.Timestamp;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RatingModelInfoTest {

    @Test
    void testNoArgsConstructorAndSetters() {
        Timestamp commentUpdatedOn = new Timestamp(1000L);
        Timestamp updatedOn = new Timestamp(2000L);
        Timestamp createdOn = new Timestamp(3000L);

        RatingModelInfo info = new RatingModelInfo();
        info.setActivityId("activity-1");
        info.setCommentUpdatedOn(commentUpdatedOn);
        info.setCommentBy("commenter");
        info.setReview("review text");
        info.setRating(4.5f);
        info.setComment("comment text");
        info.setUpdatedOn(updatedOn);
        info.setActivityType("course");
        info.setUserId("user-1");
        info.setCreatedOn(createdOn);
        info.setRecommended("yes");

        assertEquals("activity-1", info.getActivityId());
        assertEquals(commentUpdatedOn, info.getCommentUpdatedOn());
        assertEquals("commenter", info.getCommentBy());
        assertEquals("review text", info.getReview());
        assertEquals(4.5f, info.getRating());
        assertEquals("comment text", info.getComment());
        assertEquals(updatedOn, info.getUpdatedOn());
        assertEquals("course", info.getActivityType());
        assertEquals("user-1", info.getUserId());
        assertEquals(createdOn, info.getCreatedOn());
        assertEquals("yes", info.getRecommended());
    }

    @Test
    void testAllArgsConstructor() {
        Timestamp commentUpdatedOn = new Timestamp(1000L);
        Timestamp updatedOn = new Timestamp(2000L);
        Timestamp createdOn = new Timestamp(3000L);

        RatingModelInfo info = new RatingModelInfo("activity-2", commentUpdatedOn, "commenter-2",
                "review-2", 3.5f, "comment-2", updatedOn, "content", "user-2", createdOn, "no");

        assertEquals("activity-2", info.getActivityId());
        assertEquals(commentUpdatedOn, info.getCommentUpdatedOn());
        assertEquals("commenter-2", info.getCommentBy());
        assertEquals("review-2", info.getReview());
        assertEquals(3.5f, info.getRating());
        assertEquals("comment-2", info.getComment());
        assertEquals(updatedOn, info.getUpdatedOn());
        assertEquals("content", info.getActivityType());
        assertEquals("user-2", info.getUserId());
        assertEquals(createdOn, info.getCreatedOn());
        assertEquals("no", info.getRecommended());
    }
}
