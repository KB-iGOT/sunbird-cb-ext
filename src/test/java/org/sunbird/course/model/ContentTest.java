package org.sunbird.course.model;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ContentTest {

	@Test
	void testGettersAndSettersWithValues() {
		Content content = new Content();
		Trackable trackable = new Trackable();
		content.setTrackable(trackable);
		content.setInstructions("instructions");
		content.setIdentifier("id-1");
		content.setPurpose("purpose");
		content.setChannel("channel");
		content.setOrganisation(Collections.singletonList("org1"));
		content.setDescription("description");
		content.setCreatorLogo("logo");
		content.setMimeType("mime");
		content.setPosterImage("poster");
		content.setIdealScreenSize("large");
		content.setVersion(1);
		content.setPkgVersion(2);
		content.setObjectType("Content");
		content.setLearningMode("online");
		content.setDuration("3600");
		content.setLicense("license");
		content.setAppIcon("icon");
		content.setPrimaryCategory("Course");
		content.setName("name");
		content.setLastUpdatedOn("2024-01-01");
		content.setContentType("Course");

		assertEquals(trackable, content.getTrackable());
		assertEquals("instructions", content.getInstructions());
		assertEquals("id-1", content.getIdentifier());
		assertEquals("purpose", content.getPurpose());
		assertEquals("channel", content.getChannel());
		assertEquals(Collections.singletonList("org1"), content.getOrganisation());
		assertEquals("description", content.getDescription());
		assertEquals("logo", content.getCreatorLogo());
		assertEquals("mime", content.getMimeType());
		assertEquals("poster", content.getPosterImage());
		assertEquals("large", content.getIdealScreenSize());
		assertEquals(1, content.getVersion());
		assertEquals(2, content.getPkgVersion());
		assertEquals("Content", content.getObjectType());
		assertEquals("online", content.getLearningMode());
		assertEquals("3600", content.getDuration());
		assertEquals("license", content.getLicense());
		assertEquals("icon", content.getAppIcon());
		assertEquals("Course", content.getPrimaryCategory());
		assertEquals("name", content.getName());
		assertEquals("2024-01-01", content.getLastUpdatedOn());
		assertEquals("Course", content.getContentType());

		String toString = content.toString();
		assertNotNull(toString);
		assertTrue(toString.contains("name"));
		assertTrue(toString.endsWith("]"));
	}

	@Test
	void testToStringWithNullValues() {
		Content content = new Content();
		String toString = content.toString();
		assertNotNull(toString);
		assertTrue(toString.contains("<null>"));
		assertTrue(toString.endsWith("]"));
		assertNull(content.getTrackable());
		assertNull(content.getOrganisation());
	}
}
