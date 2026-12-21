package org.sunbird.assessment.repo;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Date;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class UserAssessmentMasterModelTest {

    @Test
    void testNoArgConstructorAndSetters() {
        UserAssessmentMasterModel model = new UserAssessmentMasterModel();
        UserAssessmentMasterPrimaryKeyModel key = new UserAssessmentMasterPrimaryKeyModel("rootOrg1", new Date(),
                "parentSourceId1", BigDecimal.valueOf(50), UUID.randomUUID());
        Date dateCreated = new Date();

        model.setPrimaryKey(key);
        model.setCorrectCount(5);
        model.setDateCreated(dateCreated);
        model.setIncorrectCount(2);
        model.setNotAnsweredCount(1);
        model.setParentContentType("course");
        model.setPassPercent(BigDecimal.valueOf(80));
        model.setSourceId("source1");
        model.setSourceTitle("title1");
        model.setUser_id("user1");

        assertEquals(key, model.getPrimaryKey());
        assertEquals(5, model.getCorrectCount());
        assertEquals(dateCreated, model.getDateCreated());
        assertEquals(2, model.getIncorrectCount());
        assertEquals(1, model.getNotAnsweredCount());
        assertEquals("course", model.getParentContentType());
        assertEquals(BigDecimal.valueOf(80), model.getPassPercent());
        assertEquals("source1", model.getSourceId());
        assertEquals("title1", model.getSourceTitle());
        assertEquals("user1", model.getUserId());
    }

    @Test
    void testAllArgsConstructor() {
        UserAssessmentMasterPrimaryKeyModel key = new UserAssessmentMasterPrimaryKeyModel();
        Date dateCreated = new Date();
        UserAssessmentMasterModel model = new UserAssessmentMasterModel(key, 5, dateCreated, 2, 1, "course",
                BigDecimal.valueOf(80), "source1", "title1", "user1");

        assertEquals(key, model.getPrimaryKey());
        assertEquals(5, model.getCorrectCount());
        assertEquals(dateCreated, model.getDateCreated());
        assertEquals(2, model.getIncorrectCount());
        assertEquals(1, model.getNotAnsweredCount());
        assertEquals("course", model.getParentContentType());
        assertEquals(BigDecimal.valueOf(80), model.getPassPercent());
        assertEquals("source1", model.getSourceId());
        assertEquals("title1", model.getSourceTitle());
        assertEquals("user1", model.getUserId());
    }

    @Test
    void testToString() {
        UserAssessmentMasterModel model = new UserAssessmentMasterModel();
        model.setUser_id("user1");
        assertNotNull(model.toString());
        assertEquals(true, model.toString().contains("user1"));
    }
}
