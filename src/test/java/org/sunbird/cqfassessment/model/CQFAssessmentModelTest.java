package org.sunbird.cqfassessment.model;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CQFAssessmentModelTest {

    @Test
    void noArgConstructor_initializesDefaultCollections() {
        CQFAssessmentModel model = new CQFAssessmentModel();

        assertNull(model.getUserId());
        assertNull(model.getAssessmentIdentifier());
        assertNull(model.getContentId());
        assertNull(model.getVersionKey());
        assertNotNull(model.getSectionListFromSubmitRequest());
        assertTrue(model.getSectionListFromSubmitRequest().isEmpty());
        assertNotNull(model.getHierarchySectionList());
        assertTrue(model.getHierarchySectionList().isEmpty());
        assertNotNull(model.getAssessmentHierarchy());
        assertTrue(model.getAssessmentHierarchy().isEmpty());
        assertNotNull(model.getExistingAssessmentData());
        assertTrue(model.getExistingAssessmentData().isEmpty());
    }

    @Test
    void fourArgConstructor_setsBasicFields() {
        CQFAssessmentModel model = new CQFAssessmentModel("user1", "assess1", "content1", "v1");

        assertEquals("user1", model.getUserId());
        assertEquals("assess1", model.getAssessmentIdentifier());
        assertEquals("content1", model.getContentId());
        assertEquals("v1", model.getVersionKey());
        assertNotNull(model.getSectionListFromSubmitRequest());
        assertTrue(model.getSectionListFromSubmitRequest().isEmpty());
    }

    @Test
    void sixArgConstructor_setsCollectionFields() {
        List<Map<String, Object>> sectionList = new ArrayList<>();
        Map<String, Object> section = new HashMap<>();
        section.put("id", "section1");
        sectionList.add(section);

        List<Map<String, Object>> hierarchySectionList = new ArrayList<>();
        hierarchySectionList.add(section);

        Map<String, Object> assessmentHierarchy = new HashMap<>();
        assessmentHierarchy.put("key", "value");

        Map<String, Object> existingAssessmentData = new HashMap<>();
        existingAssessmentData.put("status", "SUBMITTED");

        CQFAssessmentModel model = new CQFAssessmentModel("user2", sectionList, assessmentHierarchy,
                hierarchySectionList, existingAssessmentData, "errMsg");

        assertEquals("user2", model.getUserId());
        assertEquals(sectionList, model.getSectionListFromSubmitRequest());
        assertEquals(assessmentHierarchy, model.getAssessmentHierarchy());
        assertEquals(hierarchySectionList, model.getHierarchySectionList());
        assertEquals(existingAssessmentData, model.getExistingAssessmentData());
        assertNull(model.getAssessmentIdentifier());
        assertNull(model.getContentId());
        assertNull(model.getVersionKey());
    }
}
