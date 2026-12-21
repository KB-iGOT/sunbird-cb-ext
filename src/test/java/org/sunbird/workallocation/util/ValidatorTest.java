package org.sunbird.workallocation.util;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.util.IndexerService;
import org.sunbird.core.exception.BadRequestException;
import org.sunbird.workallocation.model.SearchCriteria;
import org.sunbird.workallocation.model.WorkAllocationDTO;
import org.sunbird.workallocation.model.WorkAllocationDTOV2;
import org.sunbird.workallocation.model.WorkOrderDTO;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ValidatorTest {

    private IndexerService indexerService;
    private Validator validator;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        indexerService = mock(IndexerService.class);
        validator = new Validator(indexerService);
        validator.workOrderIndex = "work-order-index";
        validator.workOrderIndexType = "work-order-type";
    }

    // ---------- validateCriteria ----------

    @Test
    void validateCriteria_emptyDepartmentName_throws() {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setDepartmentName("");
        criteria.setStatus(WorkAllocationConstants.DRAFT_STATUS);

        BadRequestException ex = assertThrows(BadRequestException.class, () -> validator.validateCriteria(criteria));
        assertTrue(ex.getMessage().contains("Department name can not be empty"));
    }

    @Test
    void validateCriteria_emptyStatus_throws() {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setDepartmentName("dept1");
        criteria.setStatus("");

        BadRequestException ex = assertThrows(BadRequestException.class, () -> validator.validateCriteria(criteria));
        assertTrue(ex.getMessage().contains("Status can not be empty"));
    }

    @Test
    void validateCriteria_invalidStatus_throws() {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setDepartmentName("dept1");
        criteria.setStatus("InvalidStatus");

        BadRequestException ex = assertThrows(BadRequestException.class, () -> validator.validateCriteria(criteria));
        assertTrue(ex.getMessage().contains("Trying to send wrong status"));
    }

    @Test
    void validateCriteria_validInput_doesNotThrow() {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setDepartmentName("dept1");
        criteria.setStatus(WorkAllocationConstants.DRAFT_STATUS);

        assertDoesNotThrow(() -> validator.validateCriteria(criteria));
    }

    // ---------- validateWorkAllocationReq ----------

    @Test
    void validateWorkAllocationReq_emptyStatus_throws() {
        WorkAllocationDTO dto = new WorkAllocationDTO();
        dto.setStatus("");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkAllocationReq(dto, WorkAllocationConstants.ADD));
        assertTrue(ex.getMessage().contains("Status can not be empty"));
    }

    @Test
    void validateWorkAllocationReq_addWithNonDraftStatus_throws() {
        WorkAllocationDTO dto = new WorkAllocationDTO();
        dto.setStatus(WorkAllocationConstants.PUBLISHED_STATUS);

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkAllocationReq(dto, WorkAllocationConstants.ADD));
        assertTrue(ex.getMessage().contains("Status should be 'draft' in ADD operation"));
    }

    @Test
    void validateWorkAllocationReq_updateWithEmptyWaId_throws() {
        WorkAllocationDTO dto = new WorkAllocationDTO();
        dto.setStatus(WorkAllocationConstants.DRAFT_STATUS);
        dto.setWaId("");
        dto.setUserId("user1");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkAllocationReq(dto, WorkAllocationConstants.UPDATE));
        assertTrue(ex.getMessage().contains("Wa Id can not be empty"));
    }

    @Test
    void validateWorkAllocationReq_updateWithEmptyUserId_throws() {
        WorkAllocationDTO dto = new WorkAllocationDTO();
        dto.setStatus(WorkAllocationConstants.DRAFT_STATUS);
        dto.setWaId("wa1");
        dto.setUserId("");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkAllocationReq(dto, WorkAllocationConstants.UPDATE));
        assertTrue(ex.getMessage().contains("User Id can not be empty"));
    }

    @Test
    void validateWorkAllocationReq_emptyDeptId_throws() {
        WorkAllocationDTO dto = new WorkAllocationDTO();
        dto.setStatus(WorkAllocationConstants.DRAFT_STATUS);
        dto.setDeptId("");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkAllocationReq(dto, WorkAllocationConstants.ADD));
        assertTrue(ex.getMessage().contains("Department id can not be empty"));
    }

    @Test
    void validateWorkAllocationReq_emptyDeptName_throws() {
        WorkAllocationDTO dto = new WorkAllocationDTO();
        dto.setStatus(WorkAllocationConstants.DRAFT_STATUS);
        dto.setDeptId("dept1");
        dto.setDeptName("");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkAllocationReq(dto, WorkAllocationConstants.ADD));
        assertTrue(ex.getMessage().contains("Department name can not be empty"));
    }

    @Test
    void validateWorkAllocationReq_validAddRequest_doesNotThrow() {
        WorkAllocationDTO dto = new WorkAllocationDTO();
        dto.setStatus(WorkAllocationConstants.DRAFT_STATUS);
        dto.setDeptId("dept1");
        dto.setDeptName("Department One");

        assertDoesNotThrow(() -> validator.validateWorkAllocationReq(dto, WorkAllocationConstants.ADD));
    }

    @Test
    void validateWorkAllocationReq_validUpdateRequest_doesNotThrow() {
        WorkAllocationDTO dto = new WorkAllocationDTO();
        dto.setStatus(WorkAllocationConstants.DRAFT_STATUS);
        dto.setWaId("wa1");
        dto.setUserId("user1");
        dto.setDeptId("dept1");
        dto.setDeptName("Department One");

        assertDoesNotThrow(() -> validator.validateWorkAllocationReq(dto, WorkAllocationConstants.UPDATE));
    }

    // ---------- validateWorkOrder ----------

    @Test
    void validateWorkOrder_emptyDeptIdOrName_throws() {
        WorkOrderDTO dto = new WorkOrderDTO();
        dto.setDeptId("");
        dto.setDeptName("");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkOrder(dto, WorkAllocationConstants.ADD));
        assertTrue(ex.getMessage().contains("Department id/name should not be empty"));
    }

    @Test
    void validateWorkOrder_emptyName_throws() {
        WorkOrderDTO dto = new WorkOrderDTO();
        dto.setDeptId("dept1");
        dto.setDeptName("Department One");
        dto.setName("");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkOrder(dto, WorkAllocationConstants.ADD));
        assertTrue(ex.getMessage().contains("Work order name should not be empty"));
    }

    @Test
    void validateWorkOrder_addRequest_doesNotThrow() {
        WorkOrderDTO dto = new WorkOrderDTO();
        dto.setDeptId("dept1");
        dto.setDeptName("Department One");
        dto.setName("Work Order One");

        assertDoesNotThrow(() -> validator.validateWorkOrder(dto, WorkAllocationConstants.ADD));
    }

    @Test
    void validateWorkOrder_updateWithEmptyId_throws() {
        WorkOrderDTO dto = new WorkOrderDTO();
        dto.setDeptId("dept1");
        dto.setDeptName("Department One");
        dto.setName("Work Order One");
        dto.setId("");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkOrder(dto, WorkAllocationConstants.UPDATE));
        assertTrue(ex.getMessage().contains("Work order Id should not be empty"));
    }

    @Test
    void validateWorkOrder_updateWithNoExistingRecord_throws() {
        WorkOrderDTO dto = new WorkOrderDTO();
        dto.setDeptId("dept1");
        dto.setDeptName("Department One");
        dto.setName("Work Order One");
        dto.setId("wo1");

        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(Collections.emptyMap());

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkOrder(dto, WorkAllocationConstants.UPDATE));
        assertTrue(ex.getMessage().contains("No record found on given work order Id"));
    }

    @Test
    void validateWorkOrder_updateWithEmptyStatus_throws() {
        WorkOrderDTO dto = new WorkOrderDTO();
        dto.setDeptId("dept1");
        dto.setDeptName("Department One");
        dto.setName("Work Order One");
        dto.setId("wo1");
        dto.setStatus("");

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put("status", WorkAllocationConstants.DRAFT_STATUS);
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existingRecord);

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkOrder(dto, WorkAllocationConstants.UPDATE));
        assertTrue(ex.getMessage().contains("Work order status should not be empty"));
    }

    @Test
    void validateWorkOrder_publishedToDraftTransition_throws() {
        WorkOrderDTO dto = new WorkOrderDTO();
        dto.setDeptId("dept1");
        dto.setDeptName("Department One");
        dto.setName("Work Order One");
        dto.setId("wo1");
        dto.setStatus(WorkAllocationConstants.DRAFT_STATUS);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put("status", WorkAllocationConstants.PUBLISHED_STATUS);
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existingRecord);

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkOrder(dto, WorkAllocationConstants.UPDATE));
        assertTrue(ex.getMessage().contains("can't move to"));
    }

    @Test
    void validateWorkOrder_archivedStatusCannotMoveFurther_throws() {
        WorkOrderDTO dto = new WorkOrderDTO();
        dto.setDeptId("dept1");
        dto.setDeptName("Department One");
        dto.setName("Work Order One");
        dto.setId("wo1");
        dto.setStatus(WorkAllocationConstants.PUBLISHED_STATUS);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put("status", WorkAllocationConstants.ARCHIVED_STATUS);
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existingRecord);

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkOrder(dto, WorkAllocationConstants.UPDATE));
        assertTrue(ex.getMessage().contains("can't move further"));
    }

    @Test
    void validateWorkOrder_updateWithValidStatusTransition_doesNotThrow() {
        WorkOrderDTO dto = new WorkOrderDTO();
        dto.setDeptId("dept1");
        dto.setDeptName("Department One");
        dto.setName("Work Order One");
        dto.setId("wo1");
        dto.setStatus(WorkAllocationConstants.PUBLISHED_STATUS);

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put("status", WorkAllocationConstants.DRAFT_STATUS);
        when(indexerService.readEntity(anyString(), anyString(), anyString())).thenReturn(existingRecord);

        assertDoesNotThrow(() -> validator.validateWorkOrder(dto, WorkAllocationConstants.UPDATE));
    }

    // ---------- validateSearchCriteria ----------

    @Test
    void validateSearchCriteria_emptyStatus_throws() {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setStatus("");
        criteria.setDepartmentName("dept1");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateSearchCriteria(criteria));
        assertTrue(ex.getMessage().contains("Status should not be empty"));
    }

    @Test
    void validateSearchCriteria_emptyDepartmentName_throws() {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setStatus(WorkAllocationConstants.DRAFT_STATUS);
        criteria.setDepartmentName("");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateSearchCriteria(criteria));
        assertTrue(ex.getMessage().contains("Department should not be empty"));
    }

    @Test
    void validateSearchCriteria_validInput_doesNotThrow() {
        SearchCriteria criteria = new SearchCriteria();
        criteria.setStatus(WorkAllocationConstants.DRAFT_STATUS);
        criteria.setDepartmentName("dept1");

        assertDoesNotThrow(() -> validator.validateSearchCriteria(criteria));
    }

    @Test
    void validateWorkAllocation_updateWithEmptyId_throws() {
        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        dto.setWorkOrderId("wo1");
        dto.setUserName("user1");
        dto.setId("");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> validator.validateWorkAllocation(dto, WorkAllocationConstants.UPDATE));
        assertTrue(ex.getMessage().contains("Id should not be empty"));
    }

    @Test
    void validateWorkAllocation_updateWithId_doesNotThrowForIdCheck() {
        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        dto.setWorkOrderId("wo1");
        dto.setUserName("user1");
        dto.setId("alloc1");

        // Should pass through without throwing since id is present.
        validator.validateWorkAllocation(dto, WorkAllocationConstants.UPDATE);
    }

    @Test
    void validateWorkAllocation_addReqType_idCheckSkipped() {
        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        dto.setWorkOrderId("wo1");
        dto.setUserName("user1");
        dto.setId("");

        // ADD request type should not trigger the UPDATE-only id check.
        validator.validateWorkAllocation(dto, WorkAllocationConstants.ADD);
    }

    @Test
    void validateWorkAllocation_emptyWorkOrderId_throws() {
        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        dto.setWorkOrderId("");

        assertThrows(BadRequestException.class,
                () -> validator.validateWorkAllocation(dto, WorkAllocationConstants.ADD));
    }

    @Test
    void validateWorkAllocation_emptyUserName_throws() {
        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        dto.setWorkOrderId("wo1");
        dto.setUserName("");

        assertThrows(BadRequestException.class,
                () -> validator.validateWorkAllocation(dto, WorkAllocationConstants.ADD));
    }
}
