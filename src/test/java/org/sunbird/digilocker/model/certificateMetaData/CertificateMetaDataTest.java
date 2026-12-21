package org.sunbird.digilocker.model.certificateMetaData;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import org.junit.jupiter.api.Test;

class CertificateMetaDataTest {

    @Test
    void testDefaultConstructorValues() {
        CertificateMetaData data = new CertificateMetaData();
        assertEquals("99", data.getLanguage());
        assertEquals("", data.getName());
        assertEquals("", data.getType());
        assertEquals("", data.getNumber());
        assertEquals("", data.getPrevNumber());
        assertEquals("", data.getExpiryDate());
        assertEquals("", data.getValidFromDate());
        assertEquals("", data.getIssuedAt());
        assertEquals(null, data.getIssueDate());
        assertEquals("A", data.getStatus());
        assertNotNull(data.getIssuedBy());
        assertNotNull(data.getIssuedTo());
        assertNotNull(data.getCertificateData());
    }

    @Test
    void testGettersAndSetters() {
        CertificateMetaData data = new CertificateMetaData();
        CertificateIssuedBy issuedBy = new CertificateIssuedBy();
        CertificateIssuedTo issuedTo = new CertificateIssuedTo();
        CertificateData certificateData = new CertificateData();

        data.setLanguage("en");
        data.setName("name1");
        data.setType("type1");
        data.setNumber("num1");
        data.setPrevNumber("prev1");
        data.setExpiryDate("2030-01-01");
        data.setValidFromDate("2020-01-01");
        data.setIssuedAt("location1");
        data.setIssueDate("2021-01-01");
        data.setStatus("I");
        data.setIssuedBy(issuedBy);
        data.setIssuedTo(issuedTo);
        data.setCertificateData(certificateData);
        data.setSignature("sig1");

        assertEquals("en", data.getLanguage());
        assertEquals("name1", data.getName());
        assertEquals("type1", data.getType());
        assertEquals("num1", data.getNumber());
        assertEquals("prev1", data.getPrevNumber());
        assertEquals("2030-01-01", data.getExpiryDate());
        assertEquals("2020-01-01", data.getValidFromDate());
        assertEquals("location1", data.getIssuedAt());
        assertEquals("2021-01-01", data.getIssueDate());
        assertEquals("I", data.getStatus());
        assertEquals(issuedBy, data.getIssuedBy());
        assertEquals(issuedTo, data.getIssuedTo());
        assertEquals(certificateData, data.getCertificateData());
        assertEquals("sig1", data.getSignature());
    }
}
