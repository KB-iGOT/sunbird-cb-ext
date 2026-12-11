package org.sunbird.audit.model;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class AuditModelTest {

    @Test
    void gettersAndSetters_roundTripAllFields() {
        AuditModel model = new AuditModel();

        model.setOrgId("org1");
        model.setAuditType("audit-type");
        model.setCreatedDate("2024-01-01");
        model.setCreatedBy("creator1");
        model.setUpdatedDate("2024-02-01");
        model.setUpdatedBy("updater1");

        Map<String, Object> transactionDetails = new HashMap<>();
        transactionDetails.put("txId", "tx123");
        model.setTransactionDetails(transactionDetails);

        model.setPosition("Manager");
        model.setTotalPositionsFilled(5);
        model.setTotalPositionsVacant(2);
        model.setBudgetYear("2024-25");

        List<Map<String, String>> proofDocs = new ArrayList<>();
        Map<String, String> doc = new HashMap<>();
        doc.put("docName", "proof.pdf");
        proofDocs.add(doc);
        model.setProofDocs(proofDocs);

        model.setSalaryBudgetAllocated(100000L);
        model.setSchemeName("Scheme A");
        model.setTrainingBudgetAllocated(50000L);
        model.setTrainingBudgetUtilization(25000L);

        assertEquals("org1", model.getOrgId());
        assertEquals("audit-type", model.getAuditType());
        assertEquals("2024-01-01", model.getCreatedDate());
        assertEquals("creator1", model.getCreatedBy());
        assertEquals("2024-02-01", model.getUpdatedDate());
        assertEquals("updater1", model.getUpdatedBy());
        assertEquals(transactionDetails, model.getTransactionDetails());
        assertEquals("Manager", model.getPosition());
        assertEquals(5, model.getTotalPositionsFilled());
        assertEquals(2, model.getTotalPositionsVacant());
        assertEquals("2024-25", model.getBudgetYear());
        assertEquals(proofDocs, model.getProofDocs());
        assertEquals(100000L, model.getSalaryBudgetAllocated());
        assertEquals("Scheme A", model.getSchemeName());
        assertEquals(50000L, model.getTrainingBudgetAllocated());
        assertEquals(25000L, model.getTrainingBudgetUtilization());
    }

    @Test
    void defaultState_stringAndObjectFieldsAreNull_numericFieldsAreZero() {
        AuditModel model = new AuditModel();

        assertNull(model.getOrgId());
        assertNull(model.getAuditType());
        assertNull(model.getCreatedDate());
        assertNull(model.getCreatedBy());
        assertNull(model.getUpdatedDate());
        assertNull(model.getUpdatedBy());
        assertNull(model.getTransactionDetails());
        assertNull(model.getPosition());
        assertNull(model.getBudgetYear());
        assertNull(model.getProofDocs());
        assertNull(model.getSchemeName());
        assertEquals(0, model.getTotalPositionsFilled());
        assertEquals(0, model.getTotalPositionsVacant());
        assertEquals(0L, model.getSalaryBudgetAllocated());
        assertEquals(0L, model.getTrainingBudgetAllocated());
        assertEquals(0L, model.getTrainingBudgetUtilization());
    }
}
