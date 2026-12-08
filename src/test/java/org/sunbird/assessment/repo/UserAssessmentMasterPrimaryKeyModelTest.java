package org.sunbird.assessment.repo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.Date;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class UserAssessmentMasterPrimaryKeyModelTest {

    @Test
    void testNoArgConstructorAndSetters() {
        UserAssessmentMasterPrimaryKeyModel model = new UserAssessmentMasterPrimaryKeyModel();
        Date now = new Date();
        UUID id = UUID.randomUUID();

        model.setRootOrg("org1");
        model.setTsCreated(now);
        model.setParentSourceId("parent1");
        model.setResultPercent(new BigDecimal("75.5"));
        model.setId(id);

        assertEquals("org1", model.getRootOrg());
        assertEquals(now, model.getTsCreated());
        assertEquals("parent1", model.getParentSourceId());
        assertEquals(new BigDecimal("75.5"), model.getResultPercent());
        assertEquals(id, model.getId());
    }

    @Test
    void testAllArgsConstructor() {
        Date now = new Date();
        UUID id = UUID.randomUUID();
        UserAssessmentMasterPrimaryKeyModel model = new UserAssessmentMasterPrimaryKeyModel("org2", now, "parent2",
                new BigDecimal("50.0"), id);

        assertEquals("org2", model.getRootOrg());
        assertEquals(now, model.getTsCreated());
        assertEquals("parent2", model.getParentSourceId());
        assertEquals(new BigDecimal("50.0"), model.getResultPercent());
        assertEquals(id, model.getId());
    }

    @Test
    void testToString() {
        Date now = new Date();
        UUID id = UUID.randomUUID();
        UserAssessmentMasterPrimaryKeyModel model = new UserAssessmentMasterPrimaryKeyModel("org3", now, "parent3",
                new BigDecimal("10.0"), id);

        String result = model.toString();
        assertTrue(result.contains("org3"));
        assertTrue(result.contains("parent3"));
    }
}
