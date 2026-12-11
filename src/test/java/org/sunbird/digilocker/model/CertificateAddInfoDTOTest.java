package org.sunbird.digilocker.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CertificateAddInfoDTOTest {

    @Test
    void testGettersAndSetters() {
        CertificateAddInfoDTO dto = new CertificateAddInfoDTO();
        dto.setCertificateName("cert-name");
        dto.setDocumentName("doc-name");
        dto.setDocumentInfo("doc-info");
        dto.setCertificateId("cert-id");
        dto.setCertificateIssueOn("2024-01-01");
        dto.setUserName("user-name");
        dto.setSwd("swd-value");
        dto.setSwdIndicator("S/O");
        dto.setVtc("vtc-value");
        dto.setLocality("locality-value");
        dto.setDistrict("district-value");
        dto.setState("state-value");

        assertEquals("cert-name", dto.getCertificateName());
        assertEquals("doc-name", dto.getDocumentName());
        assertEquals("doc-info", dto.getDocumentInfo());
        assertEquals("cert-id", dto.getCertificateId());
        assertEquals("2024-01-01", dto.getCertificateIssueOn());
        assertEquals("user-name", dto.getUserName());
        assertEquals("swd-value", dto.getSwd());
        assertEquals("S/O", dto.getSwdIndicator());
        assertEquals("vtc-value", dto.getVtc());
        assertEquals("locality-value", dto.getLocality());
        assertEquals("district-value", dto.getDistrict());
        assertEquals("state-value", dto.getState());
    }
}
