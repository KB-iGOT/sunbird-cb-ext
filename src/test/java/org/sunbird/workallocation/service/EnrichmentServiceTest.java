package org.sunbird.workallocation.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.workallocation.model.WorkAllocationDTOV2;
import org.sunbird.workallocation.model.WorkOrderDTO;
import org.sunbird.workallocation.util.WorkAllocationConstants;

import java.util.HashMap;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.when;

class EnrichmentServiceTest {

    @Mock
    private AllocationServiceV2 allocationServiceV2;

    private EnrichmentService enrichmentService;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        enrichmentService = new EnrichmentService();
        setField("allocationServiceV2", allocationServiceV2);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = EnrichmentService.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(enrichmentService, value);
    }

    private HashMap<String, Object> userMap(String userId, String firstName) {
        HashMap<String, Object> userInfo = new HashMap<>();
        userInfo.put("first_name", firstName);
        HashMap<String, Object> usersMap = new HashMap<>();
        usersMap.put(userId, userInfo);
        return usersMap;
    }

    // ---------- enrichWorkOrder ----------

    @Test
    void enrichWorkOrder_addReqType_initializesDraftWorkOrder() {
        when(allocationServiceV2.getUsersResult(anySet())).thenReturn(userMap("user1", "John"));

        WorkOrderDTO dto = new WorkOrderDTO();
        enrichmentService.enrichWorkOrder(dto, "user1", WorkAllocationConstants.ADD);

        assertEquals(WorkAllocationConstants.DRAFT_STATUS, dto.getStatus());
        assertNotNull(dto.getId());
        assertEquals("user1", dto.getCreatedBy());
        assertEquals("user1", dto.getUpdatedBy());
        assertNull(dto.getUserIds());
        assertEquals("John", dto.getCreatedByName());
        assertEquals("John", dto.getUpdatedByName());
    }

    @Test
    void enrichWorkOrder_nonAddReqType_onlyUpdatesMetadata() {
        when(allocationServiceV2.getUsersResult(anySet())).thenReturn(userMap("user1", "John"));

        WorkOrderDTO dto = new WorkOrderDTO();
        dto.setCreatedBy("creator1");
        dto.setCreatedByName("Existing");
        enrichmentService.enrichWorkOrder(dto, "user1", "edit");

        assertEquals("user1", dto.getUpdatedBy());
        // Since createdByName already set, it should not be overwritten via lookup.
        assertEquals("Existing", dto.getCreatedByName());
    }

    @Test
    void enrichWorkOrder_userLookupMissingFirstName_setsEmptyName() {
        // Non-empty map (so ObjectUtils.isEmpty treats it as present) but without a first_name field.
        HashMap<String, Object> userInfo = new HashMap<>();
        userInfo.put("email", "user1@example.com");
        HashMap<String, Object> usersMap = new HashMap<>();
        usersMap.put("user1", userInfo);
        when(allocationServiceV2.getUsersResult(anySet())).thenReturn(usersMap);

        WorkOrderDTO dto = new WorkOrderDTO();
        enrichmentService.enrichWorkOrder(dto, "user1", WorkAllocationConstants.ADD);

        assertEquals("", dto.getCreatedByName());
    }

    @Test
    void enrichWorkOrder_userLookupThrows_propagatesRuntimeException() {
        // enrichUserNamesToWorkOrder only catches IOException, so a RuntimeException from the
        // lookup call propagates out of enrichWorkOrder.
        when(allocationServiceV2.getUsersResult(anySet())).thenThrow(new RuntimeException("lookup failed"));

        WorkOrderDTO dto = new WorkOrderDTO();
        assertThrows(RuntimeException.class,
                () -> enrichmentService.enrichWorkOrder(dto, "user1", WorkAllocationConstants.ADD));
    }

    // ---------- enrichCopyWorkOrder ----------

    @Test
    void enrichCopyWorkOrder_resetsDraftFieldsAndLinks() {
        when(allocationServiceV2.getUsersResult(anySet())).thenReturn(userMap("user1", "Jane"));

        WorkOrderDTO dto = new WorkOrderDTO();
        dto.setPublishedPdfLink("http://published");
        dto.setSignedPdfLink("http://signed");

        enrichmentService.enrichCopyWorkOrder(dto, "user1");

        assertEquals(WorkAllocationConstants.DRAFT_STATUS, dto.getStatus());
        assertNotNull(dto.getId());
        assertEquals("user1", dto.getCreatedBy());
        assertEquals("user1", dto.getUpdatedBy());
        assertNull(dto.getPublishedPdfLink());
        assertNull(dto.getSignedPdfLink());
        assertEquals("Jane", dto.getCreatedByName());
    }

    // ---------- enrichWorkAllocation ----------

    @Test
    void enrichWorkAllocation_blankCreatedBy_setsCreatedByAndAt() {
        when(allocationServiceV2.getUsersResult(anySet())).thenReturn(userMap("user1", "Alice"));

        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        enrichmentService.enrichWorkAllocation(dto, "user1");

        assertEquals("user1", dto.getCreatedBy());
        assertEquals("user1", dto.getUpdatedBy());
        assertEquals("Alice", dto.getCreatedByName());
        assertEquals("Alice", dto.getUpdatedByName());
    }

    @Test
    void enrichWorkAllocation_existingCreatedBy_doesNotOverwriteCreatedAt() {
        when(allocationServiceV2.getUsersResult(anySet())).thenReturn(userMap("user2", "Bob"));

        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        dto.setCreatedBy("creator1");
        dto.setCreatedAt(999L);

        enrichmentService.enrichWorkAllocation(dto, "user2");

        assertEquals("creator1", dto.getCreatedBy());
        assertEquals(999L, dto.getCreatedAt());
        assertEquals("user2", dto.getUpdatedBy());
        assertEquals("Bob", dto.getUpdatedByName());
    }

    @Test
    void enrichWorkAllocation_userLookupThrows_isCaughtAndLogged() {
        when(allocationServiceV2.getUsersResult(anySet())).thenThrow(new RuntimeException("lookup failed"));

        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        assertDoesNotThrow(() -> enrichmentService.enrichWorkAllocation(dto, "user1"));
        assertEquals("user1", dto.getCreatedBy());
    }

    @Test
    void enrichWorkAllocation_missingUserInLookup_leavesNameUnset() {
        when(allocationServiceV2.getUsersResult(anySet())).thenReturn(new HashMap<>());

        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        enrichmentService.enrichWorkAllocation(dto, "user1");

        assertNull(dto.getCreatedByName());
        assertNull(dto.getUpdatedByName());
    }
}
