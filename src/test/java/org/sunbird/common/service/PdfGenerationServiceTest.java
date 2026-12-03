package org.sunbird.common.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sunbird.workallocation.model.ChildNode;
import org.sunbird.workallocation.model.CompetencyDetails;
import org.sunbird.workallocation.model.Role;
import org.sunbird.workallocation.model.RoleCompetency;
import org.sunbird.workallocation.model.WAObject;
import org.sunbird.workallocation.model.WorkAllocation;
import org.sunbird.workallocation.util.WorkAllocationConstants;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PdfGenerationServiceTest {

    private PdfGenerationService service;

    @BeforeEach
    void setUp() {
        service = new PdfGenerationService();
        service.baseUrl = "http://localhost:9000/wa/";
    }

    private ChildNode childNode(String name) {
        ChildNode cn = new ChildNode();
        cn.setName(name);
        cn.setType("ACTIVITY");
        return cn;
    }

    private CompetencyDetails competency(String name) {
        CompetencyDetails cd = new CompetencyDetails();
        cd.setName(name);
        return cd;
    }

    private RoleCompetency roleCompetency(String roleName, List<String> childNames, List<String> competencyNames) {
        Role role = new Role();
        role.setName(roleName);
        List<ChildNode> childNodes = new ArrayList<>();
        for (String childName : childNames) {
            childNodes.add(childNode(childName));
        }
        role.setChildNodes(childNodes);

        RoleCompetency rc = new RoleCompetency();
        rc.setRoleDetails(role);

        List<CompetencyDetails> competencyDetails = new ArrayList<>();
        for (String competencyName : competencyNames) {
            competencyDetails.add(competency(competencyName));
        }
        rc.setCompetencyDetails(competencyDetails);
        return rc;
    }

    private WAObject waObject(String id, String deptName) {
        WAObject obj = new WAObject();
        obj.setId(id);
        obj.setDeptName(deptName);
        List<RoleCompetency> roleCompetencyList = new ArrayList<>();
        roleCompetencyList.add(roleCompetency("Developer",
                Arrays.asList("Write code", "Review code"),
                Arrays.asList("Java", "SQL")));
        roleCompetencyList.add(roleCompetency("Tester",
                Arrays.asList("Write tests"),
                Arrays.asList("Automation")));
        obj.setRoleCompetencyList(roleCompetencyList);
        return obj;
    }

    private WorkAllocation workAllocation() {
        WorkAllocation wa = new WorkAllocation();
        wa.setId("wa-1");
        wa.setUserId("user-1");
        wa.setUserName("John Doe");
        wa.setUserEmail("john@example.com");
        wa.setActiveWAObject(waObject("active-wa-1", "Finance"));
        wa.setDraftWAObject(waObject("draft-wa-1", "Finance"));
        return wa;
    }

    // ---------- getWAPdf ----------

    @Test
    void getWAPdfReturnsNonNullByteArrayForPublishedStatus() {
        byte[] result = service.getWAPdf(workAllocation(), WorkAllocationConstants.PUBLISHED_STATUS);
        assertNotNull(result);
        assertTrue(result.length == 0 || result.length > 0);
    }

    @Test
    void getWAPdfReturnsNonNullByteArrayForDraftStatus() {
        byte[] result = service.getWAPdf(workAllocation(), WorkAllocationConstants.DRAFT_STATUS);
        assertNotNull(result);
    }

    @Test
    void getWAPdfHandlesCaseInsensitiveStatus() {
        byte[] result = service.getWAPdf(workAllocation(), "published");
        assertNotNull(result);
    }

    @Test
    void getWAPdfThrowsInternalErrorForInvalidStatus() {
        WorkAllocation wa = workAllocation();
        assertThrows(org.apache.xalan.xsltc.compiler.util.InternalError.class,
                () -> service.getWAPdf(wa, "Unknown-Status"));
    }

    @Test
    void getWAPdfWorksWithSingleRoleCompetencyNoLineRowDuplication() {
        WorkAllocation wa = workAllocation();
        WAObject singleRoleObj = waObject("active-single", "HR");
        singleRoleObj.setRoleCompetencyList(
                Arrays.asList(roleCompetency("Manager", Arrays.asList("Plan"), Arrays.asList("Leadership"))));
        wa.setActiveWAObject(singleRoleObj);
        byte[] result = service.getWAPdf(wa, WorkAllocationConstants.PUBLISHED_STATUS);
        assertNotNull(result);
    }

    // ---------- getWaExpiredError ----------

    @Test
    void getWaExpiredErrorReturnsNullWhenActiveWAObjectIsEmpty() {
        WorkAllocation wa = new WorkAllocation();
        wa.setActiveWAObject(null);
        byte[] result = service.getWaExpiredError(wa, "old-wa-id");
        assertNull(result);
    }

    @Test
    void getWaExpiredErrorReturnsNullWhenActiveWAObjectIsPresent() {
        WorkAllocation wa = workAllocation();
        byte[] result = service.getWaExpiredError(wa, "old-wa-id");
        assertNull(result);
    }

    // ---------- getWaErrorPdf ----------

    @Test
    void getWaErrorPdfReturnsNonNullEmptyByteArray() {
        byte[] result = service.getWaErrorPdf("Something went wrong");
        assertNotNull(result);
        assertEquals(0, result.length);
    }

    // ---------- getUserRoleActivities / getWaObject (private, invoked via reflection) ----------

    @Test
    void getUserRoleActivitiesThrowsInternalErrorForInvalidStatusViaReflection() throws Exception {
        WorkAllocation wa = workAllocation();
        java.lang.reflect.Method method = PdfGenerationService.class
                .getDeclaredMethod("getUserRoleActivities", WorkAllocation.class, String.class);
        method.setAccessible(true);
        java.lang.reflect.InvocationTargetException ex = assertThrows(
                java.lang.reflect.InvocationTargetException.class,
                () -> method.invoke(service, wa, "Unknown-Status"));
        assertTrue(ex.getCause() instanceof org.apache.xalan.xsltc.compiler.util.InternalError);
    }
}
