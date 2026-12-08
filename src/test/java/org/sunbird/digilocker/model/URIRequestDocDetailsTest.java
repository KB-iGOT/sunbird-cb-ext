package org.sunbird.digilocker.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class URIRequestDocDetailsTest {

    @Test
    void testGettersAndSetters() {
        URIRequestDocDetails details = new URIRequestDocDetails();
        details.setDOB("01-01-2000");
        details.setDigiLockerId("DL123");
        details.setDocType("CERT");
        details.setMobile("9999999999");
        details.setFullName("John Doe");
        details.setCertificateAccessCode("ACCESS123");

        assertEquals("01-01-2000", details.getDOB());
        assertEquals("DL123", details.getDigiLockerId());
        assertEquals("CERT", details.getDocType());
        assertEquals("9999999999", details.getMobile());
        assertEquals("John Doe", details.getFullName());
        assertEquals("ACCESS123", details.getCertificateAccessCode());
    }
}
