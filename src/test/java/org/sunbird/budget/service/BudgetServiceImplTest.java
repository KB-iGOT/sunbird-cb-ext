package org.sunbird.budget.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.budget.model.BudgetDocInfo;
import org.sunbird.budget.model.BudgetInfo;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class BudgetServiceImplTest {

    @Mock
    private CassandraOperation cassandraOperation;

    private BudgetServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new BudgetServiceImpl(cassandraOperation);
    }

    private BudgetInfo validBudgetInfo() {
        BudgetInfo info = new BudgetInfo();
        info.setOrgId("org1");
        info.setBudgetYear("2024");
        info.setSchemeName("Scheme1");
        info.setSalaryBudgetAllocated(1000L);
        info.setTrainingBudgetAllocated(500L);
        info.setTrainingBudgetUtilization(100L);
        return info;
    }

    // ---------- submitBudgetDetails ----------

    @Test
    void submitBudgetDetails_success() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        SBApiResponse response = service.submitBudgetDetails(validBudgetInfo(), "user1");

        assertEquals(HttpStatus.CREATED, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void submitBudgetDetails_validationFailure_returnsInternalServerError() throws Exception {
        BudgetInfo info = new BudgetInfo();
        // No fields set - will fail validation and throw inside try, caught -> 500.
        SBApiResponse response = service.submitBudgetDetails(info, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertNotNull(response.getParams().getErrmsg());
    }

    @Test
    void submitBudgetDetails_existingScheme_returnsBadRequest() throws Exception {
        List<Map<String, Object>> existing = new ArrayList<>();
        existing.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(existing);

        SBApiResponse response = service.submitBudgetDetails(validBudgetInfo(), "user1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertNotNull(response.getParams().getErr());
    }

    @Test
    void submitBudgetDetails_exceptionOnInsert_returnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.submitBudgetDetails(validBudgetInfo(), "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- submitBudgetDocDetails ----------

    private BudgetDocInfo validDocInfo() {
        BudgetDocInfo docInfo = new BudgetDocInfo();
        docInfo.setOrgId("org1");
        docInfo.setBudgetYear("2024");
        docInfo.setId("scheme1");
        docInfo.setFileName("file.pdf");
        docInfo.setFileType("pdf");
        docInfo.setFileSize("1024");
        docInfo.setFileUrl("http://file.url/file.pdf");
        return docInfo;
    }

    @Test
    void submitBudgetDocDetails_success() throws Exception {
        Map<String, Object> existingBudget = new HashMap<>();
        existingBudget.put(Constants.ORG_ID, "org1");
        existingBudget.put(Constants.ID, "scheme1");
        existingBudget.put(Constants.BUDGET_YEAR, "2024");
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingBudget);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existingList);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        SBApiResponse response = service.submitBudgetDocDetails(validDocInfo(), "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void submitBudgetDocDetails_noExistingScheme_returnsBadRequest() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.submitBudgetDocDetails(validDocInfo(), "user1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void submitBudgetDocDetails_duplicateFileUrl_returnsBadRequest() throws Exception {
        Map<String, String> proofDoc = new HashMap<>();
        proofDoc.put(Constants.BUDGET_DOC_FILE_URL, "http://file.url/file.pdf");
        List<Map<String, String>> proofDocs = new ArrayList<>();
        proofDocs.add(proofDoc);

        Map<String, Object> existingBudget = new HashMap<>();
        existingBudget.put(Constants.ORG_ID, "org1");
        existingBudget.put(Constants.ID, "scheme1");
        existingBudget.put(Constants.BUDGET_YEAR, "2024");
        existingBudget.put(Constants.PROOF_DOCS, proofDocs);
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingBudget);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existingList);

        SBApiResponse response = service.submitBudgetDocDetails(validDocInfo(), "user1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void submitBudgetDocDetails_validationFailure_returnsInternalServerError() throws Exception {
        BudgetDocInfo docInfo = new BudgetDocInfo();
        SBApiResponse response = service.submitBudgetDocDetails(docInfo, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- getBudgetDetails ----------

    @Test
    void getBudgetDetails_allYear_noRecords_returnsBadRequest() throws Exception {
        SBApiResponse response = service.getBudgetDetails("org1", "all");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getBudgetDetails_specificYear_success() throws Exception {
        List<Map<String, Object>> details = new ArrayList<>();
        details.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(details);

        SBApiResponse response = service.getBudgetDetails("org1", "2024");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.get(Constants.RESPONSE));
    }

    @Test
    void getBudgetDetails_specificYear_noRecords_returnsBadRequest() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getBudgetDetails("org1", "2024");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------- updateBudgetDetails ----------

    @Test
    void updateBudgetDetails_validationFailure_returnsInternalServerError() throws Exception {
        BudgetInfo info = new BudgetInfo();
        info.setOrgId("org1");
        // Missing id, budgetYear causes validation to throw.

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void updateBudgetDetails_noExistingRecord_returnsBadRequest() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setId("id1");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateBudgetDetails_duplicateSchemeName_returnsBadRequest() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setId("id1");

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ID, "id1");
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);

        Map<String, Object> otherSchemeRecord = new HashMap<>();
        otherSchemeRecord.put(Constants.ID, "id2");
        otherSchemeRecord.put(Constants.SCHEME_NAME, "Scheme1");
        List<Map<String, Object>> duplicateList = new ArrayList<>();
        duplicateList.add(otherSchemeRecord);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(existingList)
                .thenReturn(duplicateList);

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertNotNull(response.getParams().getErr());
    }

    @Test
    void updateBudgetDetails_success() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setId("id1");

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ID, "id1");
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(existingList)
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void updateBudgetDetails_exceptionDuringUpdate_returnsInternalServerError() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setId("id1");

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ID, "id1");
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- deleteBudgetDetails ----------

    @Test
    void deleteBudgetDetails_success() throws Exception {
        List<Map<String, Object>> existing = new ArrayList<>();
        existing.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(existing);

        SBApiResponse response = service.deleteBudgetDetails("org1", "id1", "2024");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void deleteBudgetDetails_noExistingRecord_returnsBadRequest() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.deleteBudgetDetails("org1", "id1", "2024");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void deleteBudgetDetails_exception_returnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.deleteBudgetDetails("org1", "id1", "2024");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- deleteDocBudgetDetails ----------

    @Test
    void deleteDocBudgetDetails_noExistingScheme_returnsBadRequest() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.deleteDocBudgetDetails("org1", "id1", "2024", "doc1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void deleteDocBudgetDetails_emptyProofDocs_returnsBadRequest() throws Exception {
        Map<String, Object> existingRecord = new HashMap<>();
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existingList);

        SBApiResponse response = service.deleteDocBudgetDetails("org1", "id1", "2024", "doc1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void deleteDocBudgetDetails_docNotFound_returnsBadRequest() throws Exception {
        Map<String, String> proofDoc = new HashMap<>();
        proofDoc.put(Constants.ID, "otherDoc");
        List<Map<String, String>> proofDocs = new ArrayList<>();
        proofDocs.add(proofDoc);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.PROOF_DOCS, proofDocs);
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existingList);

        SBApiResponse response = service.deleteDocBudgetDetails("org1", "id1", "2024", "doc1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void deleteDocBudgetDetails_success() throws Exception {
        Map<String, String> proofDoc = new HashMap<>();
        proofDoc.put(Constants.ID, "doc1");
        List<Map<String, String>> proofDocs = new ArrayList<>();
        proofDocs.add(proofDoc);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.PROOF_DOCS, proofDocs);
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existingList);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        SBApiResponse response = service.deleteDocBudgetDetails("org1", "id1", "2024", "doc1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void deleteDocBudgetDetails_exception_returnsInternalServerError() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.deleteDocBudgetDetails("org1", "id1", "2024", "doc1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- getBudgetAudit ----------

    @Test
    void getBudgetAudit_noData_returnsBadRequest() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getBudgetAudit("org1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void getBudgetAudit_withTransactionDetails_success() throws Exception {
        Map<String, Object> audit = new HashMap<>();
        audit.put(Constants.TRANSACTION_DETAILS,
                "{\"trainingBudgetAllocated\":500,\"trainingBudgetUtilization\":100,"
                        + "\"salaryBudgetAllocated\":1000,\"id\":\"id1\",\"proofDocs\":null,"
                        + "\"budgetYear\":\"2024\",\"schemeName\":\"Scheme1\"}");
        audit.put(Constants.CREATED_BY, "user1");
        audit.put(Constants.CREATED_DATE, "2024-01-01");
        audit.put(Constants.UPDATED_BY, "");
        audit.put(Constants.UPDATED_DATE, "");
        List<Map<String, Object>> auditData = new ArrayList<>();
        auditData.add(audit);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(auditData);

        SBApiResponse response = service.getBudgetAudit("org1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void getBudgetAudit_withoutTransactionDetails_success() throws Exception {
        Map<String, Object> audit = new HashMap<>();
        audit.put(Constants.CREATED_BY, "user1");
        audit.put(Constants.CREATED_DATE, "2024-01-01");
        List<Map<String, Object>> auditData = new ArrayList<>();
        auditData.add(audit);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(auditData);

        SBApiResponse response = service.getBudgetAudit("org1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ---------- submitBudgetDocDetails: non-matching existing proof doc then adds new one ----------

    @Test
    void submitBudgetDocDetails_nonMatchingProofDoc_addsNewProofDoc_success() throws Exception {
        Map<String, String> existingProofDoc = new HashMap<>();
        existingProofDoc.put(Constants.BUDGET_DOC_FILE_URL, "http://other.url/file.pdf");
        List<Map<String, String>> existingProofDocs = new ArrayList<>();
        existingProofDocs.add(existingProofDoc);

        Map<String, Object> existingBudget = new HashMap<>();
        existingBudget.put(Constants.ORG_ID, "org1");
        existingBudget.put(Constants.ID, "scheme1");
        existingBudget.put(Constants.BUDGET_YEAR, "2024");
        existingBudget.put(Constants.PROOF_DOCS, existingProofDocs);
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingBudget);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existingList);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        SBApiResponse response = service.submitBudgetDocDetails(validDocInfo(), "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    // ---------- submitBudgetDetails: schemeName "all" branch ----------

    @Test
    void submitBudgetDetails_allSchemeName_negativeSalary_returnsInternalServerError() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setSchemeName("all");
        info.setSalaryBudgetAllocated(-1L);

        SBApiResponse response = service.submitBudgetDetails(info, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void submitBudgetDetails_allSchemeName_validSalary_success() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setSchemeName("all");
        info.setSalaryBudgetAllocated(1000L);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        SBApiResponse response = service.submitBudgetDetails(info, "user1");

        assertEquals(HttpStatus.CREATED, response.getResponseCode());
    }

    @Test
    void submitBudgetDetails_negativeTrainingValues_returnsInternalServerError() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setTrainingBudgetAllocated(-5L);
        info.setTrainingBudgetUtilization(-5L);

        SBApiResponse response = service.submitBudgetDetails(info, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- updateBudgetDetails: null schemeName skips duplicate-name check ----------

    @Test
    void updateBudgetDetails_nullSchemeName_skipsDuplicateCheck() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setId("id1");
        info.setSchemeName(null);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ID, "id1");
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(existingList);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ---------- updateBudgetDetails: duplicate-name check matches same record id (no conflict) ----------

    @Test
    void updateBudgetDetails_duplicateCheckSameId_noConflict_success() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setId("id1");

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ID, "id1");
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);

        Map<String, Object> sameIdRecord = new HashMap<>();
        sameIdRecord.put(Constants.ID, "id1");
        sameIdRecord.put(Constants.SCHEME_NAME, "Scheme1");
        List<Map<String, Object>> duplicateList = new ArrayList<>();
        duplicateList.add(sameIdRecord);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(existingList)
                .thenReturn(duplicateList);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    // ---------- updateBudgetDetails: all numeric fields null, only non-null gets written ----------

    @Test
    void updateBudgetDetails_allNumericFieldsNull_skipsRequestFields() throws Exception {
        BudgetInfo info = new BudgetInfo();
        info.setOrgId("org1");
        info.setId("id1");
        info.setBudgetYear("2024");
        info.setSchemeName("Scheme1");

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ID, "id1");
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(existingList)
                .thenReturn(new ArrayList<>());
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    // ---------- updateBudgetDetails: empty orgId fails validation ----------

    @Test
    void updateBudgetDetails_emptyOrgId_returnsInternalServerError() throws Exception {
        BudgetInfo info = new BudgetInfo();
        info.setId("id1");
        info.setBudgetYear("2024");

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- updateBudgetDetails: schemeName present but blank string ----------

    @Test
    void updateBudgetDetails_emptySchemeNameString_returnsInternalServerError() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setId("id1");
        info.setSchemeName("");

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- updateBudgetDetails: individual negative numeric fields ----------

    @Test
    void updateBudgetDetails_negativeSalaryBudgetAllocated_returnsInternalServerError() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setId("id1");
        info.setSalaryBudgetAllocated(-100L);

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void updateBudgetDetails_negativeTrainingBudgetAllocated_returnsInternalServerError() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setId("id1");
        info.setTrainingBudgetAllocated(-50L);

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void updateBudgetDetails_negativeTrainingBudgetUtilization_returnsInternalServerError() throws Exception {
        BudgetInfo info = validBudgetInfo();
        info.setId("id1");
        info.setTrainingBudgetUtilization(-10L);

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- updateBudgetDetails: partial-null combinations through the all-flags compound check ----------

    @Test
    void updateBudgetDetails_nullSchemeNameAndSalary_removesPartialErrors_success() throws Exception {
        BudgetInfo info = new BudgetInfo();
        info.setOrgId("org1");
        info.setId("id1");
        info.setBudgetYear("2024");
        info.setTrainingBudgetAllocated(500L);
        info.setTrainingBudgetUtilization(100L);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ID, "id1");
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(existingList);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void updateBudgetDetails_nullSchemeNameSalaryAndTrainingAllocated_success() throws Exception {
        BudgetInfo info = new BudgetInfo();
        info.setOrgId("org1");
        info.setId("id1");
        info.setBudgetYear("2024");
        info.setTrainingBudgetUtilization(100L);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.ID, "id1");
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any()))
                .thenReturn(existingList);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(new SBApiResponse());

        SBApiResponse response = service.updateBudgetDetails(info, "user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ---------- deleteDocBudgetDetails: null entry inside proofDocs list ----------

    @Test
    void deleteDocBudgetDetails_nullProofDocEntry_notRemoved_returnsBadRequest() throws Exception {
        List<Map<String, String>> proofDocs = new ArrayList<>();
        proofDocs.add(null);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.PROOF_DOCS, proofDocs);
        List<Map<String, Object>> existingList = new ArrayList<>();
        existingList.add(existingRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existingList);

        SBApiResponse response = service.deleteDocBudgetDetails("org1", "id1", "2024", "doc1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }
}
