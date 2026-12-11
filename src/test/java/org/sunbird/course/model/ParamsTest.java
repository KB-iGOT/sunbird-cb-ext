package org.sunbird.course.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParamsTest {

	@Test
	void testGettersAndSettersWithValues() {
		Params params = new Params();
		params.setResmsgid("resmsg-1");
		params.setMsgid("msg-1");
		params.setStatus("SUCCESS");
		params.setErr("err-obj");
		params.setErrmsg("err-message");

		assertEquals("resmsg-1", params.getResmsgid());
		assertEquals("msg-1", params.getMsgid());
		assertEquals("SUCCESS", params.getStatus());
		assertEquals("err-obj", params.getErr());
		assertEquals("err-message", params.getErrmsg());

		String toString = params.toString();
		assertNotNull(toString);
		assertTrue(toString.contains("SUCCESS"));
		assertTrue(toString.endsWith("]"));
	}

	@Test
	void testToStringWithNullValues() {
		Params params = new Params();
		String toString = params.toString();
		assertNotNull(toString);
		assertTrue(toString.contains("<null>"));
		assertTrue(toString.endsWith("]"));
	}
}
