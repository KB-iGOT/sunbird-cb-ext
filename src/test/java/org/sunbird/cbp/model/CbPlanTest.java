package org.sunbird.cbp.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Date;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class CbPlanTest {

	@Test
	void testGettersAndSetters() {
		CbPlan plan = new CbPlan();
		UUID id = UUID.randomUUID();
		Date endDate = new Date();
		Date createdAt = new Date();
		Date updatedAt = new Date();
		Date publishedAt = new Date();
		List<String> contentList = List.of("content1");
		List<String> assignmentTypeInfo = List.of("info1");

		plan.setId(id);
		plan.setOrgId("orgId");
		plan.setName("name");
		plan.setContentType("contentType");
		plan.setContentList(contentList);
		plan.setAssignmentType("assignmentType");
		plan.setAssignmentTypeInfo(assignmentTypeInfo);
		plan.setEndDate(endDate);
		plan.setStatus("status");
		plan.setCreatedBy("createdBy");
		plan.setCreatedAt(createdAt);
		plan.setUpdatedBy("updatedBy");
		plan.setUpdatedAt(updatedAt);
		plan.setPublishedBy("publishedBy");
		plan.setPublishedAt(publishedAt);
		plan.setDraftData("draftData");
		plan.setComment("comment");
		plan.setIsApar(Boolean.TRUE);

		assertEquals(id, plan.getId());
		assertEquals("orgId", plan.getOrgId());
		assertEquals("name", plan.getName());
		assertEquals("contentType", plan.getContentType());
		assertEquals(contentList, plan.getContentList());
		assertEquals("assignmentType", plan.getAssignmentType());
		assertEquals(assignmentTypeInfo, plan.getAssignmentTypeInfo());
		assertEquals(endDate, plan.getEndDate());
		assertEquals("status", plan.getStatus());
		assertEquals("createdBy", plan.getCreatedBy());
		assertEquals(createdAt, plan.getCreatedAt());
		assertEquals("updatedBy", plan.getUpdatedBy());
		assertEquals(updatedAt, plan.getUpdatedAt());
		assertEquals("publishedBy", plan.getPublishedBy());
		assertEquals(publishedAt, plan.getPublishedAt());
		assertEquals("draftData", plan.getDraftData());
		assertEquals("comment", plan.getComment());
		assertEquals(Boolean.TRUE, plan.getIsApar());
	}

	@Test
	void testSetAparAlias() {
		CbPlan plan = new CbPlan();
		plan.setApar(Boolean.FALSE);
		assertEquals(Boolean.FALSE, plan.getIsApar());
	}
}
