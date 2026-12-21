package org.sunbird.budget.model;

import org.junit.jupiter.api.Test;
import org.sunbird.common.util.Constants;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class BudgetDocInfoTest {

    @Test
    void gettersAndSetters_roundTripAllFields() {
        BudgetDocInfo info = new BudgetDocInfo();
        info.setOrgId("org1");
        info.setBudgetYear("2026");
        info.setId("id1");
        info.setProofId("proof1");
        info.setFileName("file.pdf");
        info.setFileType("pdf");
        info.setFileSize("1024");
        info.setFileUrl("http://example.com/file.pdf");
        info.setUploadedDate("2026-01-01");
        info.setUploadedBy("user1");

        assertEquals("org1", info.getOrgId());
        assertEquals("2026", info.getBudgetYear());
        assertEquals("id1", info.getId());
        assertEquals("proof1", info.getProofId());
        assertEquals("file.pdf", info.getFileName());
        assertEquals("pdf", info.getFileType());
        assertEquals("1024", info.getFileSize());
        assertEquals("http://example.com/file.pdf", info.getFileUrl());
        assertEquals("2026-01-01", info.getUploadedDate());
        assertEquals("user1", info.getUploadedBy());
    }

    @Test
    void getProofDoc_returnsMapWithFileFieldsOnly() {
        BudgetDocInfo info = new BudgetDocInfo();
        info.setFileName("file.pdf");
        info.setFileType("pdf");
        info.setFileSize("2048");
        info.setFileUrl("http://example.com/file2.pdf");
        info.setOrgId("org1");

        Map<String, String> proofDoc = info.getProofDoc();

        assertEquals("file.pdf", proofDoc.get(Constants.BUDGET_DOC_FILE_NAME));
        assertEquals("pdf", proofDoc.get(Constants.BUDGET_DOC_FILE_TYPE));
        assertEquals("2048", proofDoc.get(Constants.BUDGET_DOC_FILE_SIZE));
        assertEquals("http://example.com/file2.pdf", proofDoc.get(Constants.BUDGET_DOC_FILE_URL));
        assertEquals(4, proofDoc.size());
    }

    @Test
    void getProofDoc_withUnsetFields_returnsMapWithNullValues() {
        BudgetDocInfo info = new BudgetDocInfo();

        Map<String, String> proofDoc = info.getProofDoc();

        assertNull(proofDoc.get(Constants.BUDGET_DOC_FILE_NAME));
        assertNull(proofDoc.get(Constants.BUDGET_DOC_FILE_TYPE));
        assertNull(proofDoc.get(Constants.BUDGET_DOC_FILE_SIZE));
        assertNull(proofDoc.get(Constants.BUDGET_DOC_FILE_URL));
    }
}
