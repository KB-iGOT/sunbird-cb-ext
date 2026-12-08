package org.sunbird.catalog.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

import org.junit.jupiter.api.Test;

class TermTest {

	@Test
	void testGettersAndSetters() {
		Term term = new Term();
		List<Term> children = List.of(new Term());

		term.setIdentifier("identifier");
		term.setCode("code");
		term.setName("name");
		term.setDescription("description");
		term.setIndex(1);
		term.setStatus("status");
		term.setChildren(children);
		term.setNoOfHoursConsumed(10);

		assertEquals("identifier", term.getIdentifier());
		assertEquals("code", term.getCode());
		assertEquals("name", term.getName());
		assertEquals("description", term.getDescription());
		assertEquals(1, term.getIndex());
		assertEquals("status", term.getStatus());
		assertEquals(children, term.getChildren());
		assertEquals(10, term.getNoOfHoursConsumed());
	}
}
