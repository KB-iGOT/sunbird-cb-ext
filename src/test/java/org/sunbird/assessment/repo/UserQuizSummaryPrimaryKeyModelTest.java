package org.sunbird.assessment.repo;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UserQuizSummaryPrimaryKeyModelTest {

    @Test
    void testNoArgConstructorAndSetters() {
        UserQuizSummaryPrimaryKeyModel model = new UserQuizSummaryPrimaryKeyModel();
        assertNull(model.getRootOrg());

        model.setRootOrg("rootOrg1");
        model.setUserId("user1");
        model.setContentId("content1");

        assertEquals("rootOrg1", model.getRootOrg());
        assertEquals("user1", model.getUserId());
        assertEquals("content1", model.getContentId());
    }

    @Test
    void testAllArgsConstructorAndToString() {
        UserQuizSummaryPrimaryKeyModel model =
                new UserQuizSummaryPrimaryKeyModel("rootOrg2", "user2", "content2");

        assertEquals("rootOrg2", model.getRootOrg());
        assertEquals("user2", model.getUserId());
        assertEquals("content2", model.getContentId());
        assertTrue(model.toString().contains("rootOrg2"));
        assertTrue(model.toString().contains("user2"));
        assertTrue(model.toString().contains("content2"));
    }
}
