package org.sunbird.assessment.repo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.math.BigDecimal;

import org.junit.jupiter.api.Test;

class UserAssessmentTopPerformerModelTest {

	@Test
	void testNoArgConstructorAndSetters() {
		UserAssessmentTopPerformerModel model = new UserAssessmentTopPerformerModel();
		UserAssessmentTopPerformerPrimaryKeyModel key = new UserAssessmentTopPerformerPrimaryKeyModel();
		model.setPrimaryKey(key);
		model.setPassPercent(BigDecimal.TEN);
		model.setSourceId("sourceId");
		model.setSourceTitle("sourceTitle");
		model.setUserId("userId");

		assertEquals(key, model.getPrimaryKey());
		assertEquals(BigDecimal.TEN, model.getPassPercent());
		assertEquals("sourceId", model.getSourceId());
		assertEquals("sourceTitle", model.getSourceTitle());
		assertEquals("userId", model.getUserId());
	}

	@Test
	void testAllArgsConstructor() {
		UserAssessmentTopPerformerPrimaryKeyModel key = new UserAssessmentTopPerformerPrimaryKeyModel();
		UserAssessmentTopPerformerModel model = new UserAssessmentTopPerformerModel(key, BigDecimal.ONE, "sourceId",
				"sourceTitle", "userId");

		assertEquals(key, model.getPrimaryKey());
		assertEquals(BigDecimal.ONE, model.getPassPercent());
		assertEquals("sourceId", model.getSourceId());
		assertEquals("sourceTitle", model.getSourceTitle());
		assertEquals("userId", model.getUserId());
		assertNotNull(model.toString());
	}
}
