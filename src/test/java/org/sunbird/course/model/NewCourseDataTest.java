package org.sunbird.course.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NewCourseDataTest {

	@Test
	void testGettersAndSettersWithValues() {
		NewCourseData data = new NewCourseData();
		Params params = new Params();
		Result result = new Result();
		data.setId("id-1");
		data.setVer("v1");
		data.setTs("2024-01-01");
		data.setParams(params);
		data.setResponseCode("OK");
		data.setResult(result);

		assertEquals("id-1", data.getId());
		assertEquals("v1", data.getVer());
		assertEquals("2024-01-01", data.getTs());
		assertEquals(params, data.getParams());
		assertEquals("OK", data.getResponseCode());
		assertEquals(result, data.getResult());

		String toString = data.toString();
		assertNotNull(toString);
		assertTrue(toString.contains("id-1"));
		assertTrue(toString.endsWith("]"));
	}

	@Test
	void testToStringWithNullValues() {
		NewCourseData data = new NewCourseData();
		String toString = data.toString();
		assertNotNull(toString);
		assertTrue(toString.contains("<null>"));
		assertTrue(toString.endsWith("]"));
	}
}
