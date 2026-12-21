package org.sunbird.assessment.repo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.math.BigDecimal;
import java.util.Date;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class UserAssessmentTopPerformerPrimaryKeyModelTest {

	@Test
	void testNoArgConstructorAndSetters() {
		UserAssessmentTopPerformerPrimaryKeyModel model = new UserAssessmentTopPerformerPrimaryKeyModel();
		Date ts = new Date();
		UUID id = UUID.randomUUID();
		model.setRootOrg("rootOrg");
		model.setParentSourceId("parentSourceId");
		model.setTsCreated(ts);
		model.setResultPercent(BigDecimal.TEN);
		model.setId(id);

		assertEquals("rootOrg", model.getRootOrg());
		assertEquals("parentSourceId", model.getParentSourceId());
		assertEquals(ts, model.getTsCreated());
		assertEquals(BigDecimal.TEN, model.getResultPercent());
		assertEquals(id, model.getId());
	}

	@Test
	void testAllArgsConstructor() {
		Date ts = new Date();
		UUID id = UUID.randomUUID();
		UserAssessmentTopPerformerPrimaryKeyModel model = new UserAssessmentTopPerformerPrimaryKeyModel("rootOrg",
				"parentSourceId", ts, BigDecimal.ONE, id);

		assertEquals("rootOrg", model.getRootOrg());
		assertEquals("parentSourceId", model.getParentSourceId());
		assertEquals(ts, model.getTsCreated());
		assertEquals(BigDecimal.ONE, model.getResultPercent());
		assertEquals(id, model.getId());
		assertNotNull(model.toString());
	}
}
