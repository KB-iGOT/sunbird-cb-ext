package org.sunbird.workallocation.util;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.util.IndexerService;
import org.sunbird.core.exception.BadRequestException;
import org.sunbird.workallocation.model.WorkAllocationDTOV2;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class ValidatorTest {

    private Validator validator;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        validator = new Validator(mock(IndexerService.class));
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
