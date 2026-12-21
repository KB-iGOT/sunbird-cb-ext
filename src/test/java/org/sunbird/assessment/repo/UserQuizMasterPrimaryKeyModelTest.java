package org.sunbird.assessment.repo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.Date;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class UserQuizMasterPrimaryKeyModelTest {

    @Test
    void testNoArgConstructorAndSetters() {
        UserQuizMasterPrimaryKeyModel model = new UserQuizMasterPrimaryKeyModel();
        Date now = new Date();
        UUID id = UUID.randomUUID();

        model.setRootOrg("org1");
        model.setTsCreated(now);
        model.setResultPercent(new BigDecimal("80.0"));
        model.setId(id);

        assertEquals("org1", model.getRootOrg());
        assertEquals(now, model.getTsCreated());
        assertEquals(new BigDecimal("80.0"), model.getResultPercent());
        assertEquals(id, model.getId());
    }

    @Test
    void testAllArgsConstructor() {
        Date now = new Date();
        UUID id = UUID.randomUUID();
        UserQuizMasterPrimaryKeyModel model = new UserQuizMasterPrimaryKeyModel("org2", now,
                new BigDecimal("60.0"), id);

        assertEquals("org2", model.getRootOrg());
        assertEquals(now, model.getTsCreated());
        assertEquals(new BigDecimal("60.0"), model.getResultPercent());
        assertEquals(id, model.getId());
    }

    @Test
    void testToString() {
        Date now = new Date();
        UUID id = UUID.randomUUID();
        UserQuizMasterPrimaryKeyModel model = new UserQuizMasterPrimaryKeyModel("org3", now,
                new BigDecimal("30.0"), id);

        String result = model.toString();
        assertTrue(result.contains("org3"));
    }
}
