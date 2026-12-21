package org.sunbird.cbp.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Date;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class CbPlanLookupTest {

	@Test
	void testGettersAndSetters() {
		CbPlanLookup lookup = new CbPlanLookup();
		UUID cbPlanId = UUID.randomUUID();
		Date endDate = new Date();
		List<String> contentList = List.of("content1", "content2");

		lookup.setOrgId("orgId");
		lookup.setAssignmentTypeInfoKey("infoKey");
		lookup.setCbPlanId(cbPlanId);
		lookup.setAssignmentType("assignmentType");
		lookup.setContentType("contentType");
		lookup.setContentList(contentList);
		lookup.setActive(true);
		lookup.setEndDate(endDate);

		assertEquals("orgId", lookup.getOrgId());
		assertEquals("infoKey", lookup.getAssignmentTypeInfoKey());
		assertEquals(cbPlanId, lookup.getCbPlanId());
		assertEquals("assignmentType", lookup.getAssignmentType());
		assertEquals("contentType", lookup.getContentType());
		assertEquals(contentList, lookup.getContentList());
		assertTrue(lookup.isActive());
		assertEquals(endDate, lookup.getEndDate());
	}
}
