package org.sunbird.digilocker.model.certificateMetaData;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class AddressTest {

	@Test
	void testNoArgConstructorDefaults() {
		Address address = new Address();
		assertEquals("", address.getType());
		assertEquals("", address.getLine1());
		assertEquals("", address.getLine2());
		assertEquals("", address.getHouse());
		assertEquals("", address.getLandmark());
		assertEquals("", address.getLocality());
		assertEquals("", address.getVtc());
		assertEquals("", address.getDistrict());
		assertEquals("", address.getPin());
		assertEquals("", address.getState());
		assertEquals("IN", address.getCountry());
	}

	@Test
	void testSetters() {
		Address address = new Address();
		address.setType("type");
		address.setLine1("line1");
		address.setLine2("line2");
		address.setHouse("house");
		address.setLandmark("landmark");
		address.setLocality("locality");
		address.setVtc("vtc");
		address.setDistrict("district");
		address.setPin("pin");
		address.setState("state");
		address.setCountry("US");

		assertEquals("type", address.getType());
		assertEquals("line1", address.getLine1());
		assertEquals("line2", address.getLine2());
		assertEquals("house", address.getHouse());
		assertEquals("landmark", address.getLandmark());
		assertEquals("locality", address.getLocality());
		assertEquals("vtc", address.getVtc());
		assertEquals("district", address.getDistrict());
		assertEquals("pin", address.getPin());
		assertEquals("state", address.getState());
		assertEquals("US", address.getCountry());
	}
}
