package org.sunbird.org.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.sunbird.common.util.Constants;
import org.sunbird.migrate.service.OrgHierarchyServiceClient;
import org.sunbird.user.service.UserUtilityService;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrgDesignationMappingServiceImplTest {

    private static final String USER_ID = "user-1";
    private static final String USER_ORG_ID = "user-org";
    private static final String OTHER_ORG_ID = "other-org";
    private static final String AUTH_TOKEN = "test-token";

    private ExtendedOrgService extendedOrgService;
    private OrgHierarchyServiceClient orgHierarchyServiceClient;
    private UserUtilityService userUtilityService;
    private OrgDesignationMappingServiceImpl service;

    @BeforeEach
    void setUp() {
        extendedOrgService = mock(ExtendedOrgService.class);
        orgHierarchyServiceClient = mock(OrgHierarchyServiceClient.class);
        userUtilityService = mock(UserUtilityService.class);

        service = new OrgDesignationMappingServiceImpl(extendedOrgService, orgHierarchyServiceClient);
        ReflectionTestUtils.setField(service, "userUtilityService", userUtilityService);
    }

    @Test
    void allowsOwnOrgWithoutOrgLookup() {
        mockUser(USER_ORG_ID);
        assertTrue(validate(USER_ORG_ID));
        verifyNoInteractions(extendedOrgService, orgHierarchyServiceClient);
    }

    @Test
    void allowsSpvUserForAnyOrgWithoutHierarchyLookup() {
        mockUser(USER_ORG_ID);
        for (String orgType : Arrays.asList("spv", "SPV")) {
            mockOrgType(USER_ORG_ID, orgType);
            assertTrue(validate(OTHER_ORG_ID), orgType);
        }
        verifyNoInteractions(orgHierarchyServiceClient);
    }

    @Test
    void allowsMinistryAndStateUserForOrgInOwnHierarchy() {
        mockUser(USER_ORG_ID);
        mockHierarchy(USER_ORG_ID, OTHER_ORG_ID);
        for (String orgType : Arrays.asList("ministry", "Ministry", "state", "State")) {
            mockOrgType(USER_ORG_ID, orgType);
            assertTrue(validate(OTHER_ORG_ID), orgType);
        }
    }

    @Test
    void rejectsMinistryAndStateUserForOrgOutsideOwnHierarchy() {
        mockUser(USER_ORG_ID);
        mockHierarchy(USER_ORG_ID, "child-org");
        for (String orgType : Arrays.asList("ministry", "state")) {
            mockOrgType(USER_ORG_ID, orgType);
            assertFalse(validate(OTHER_ORG_ID), orgType);
        }
    }

    @Test
    void rejectsMinistryUserWhenHierarchyIsUnavailable() {
        mockUser(USER_ORG_ID);
        mockOrgType(USER_ORG_ID, "ministry");
        when(orgHierarchyServiceClient.fetchMasterData(USER_ORG_ID, AUTH_TOKEN)).thenReturn(Collections.emptyList());
        assertFalse(validate(OTHER_ORG_ID));
    }

    @Test
    void rejectsOtherOrgWhenOnlyParentTypeIsMinistry() {
        mockUser(USER_ORG_ID);
        Map<String, Object> org = new HashMap<>();
        org.put(Constants.SB_ORG_TYPE_LOWER, "mdo");
        org.put(Constants.MINISTRY_OR_STATE_TYPE, "ministry");
        mockOrg(USER_ORG_ID, org);
        assertFalse(validate(OTHER_ORG_ID));
    }

    @Test
    void rejectsWhenOnlyRequestedOrgTypeIsSpv() {
        mockUser(USER_ORG_ID);
        mockOrgType(USER_ORG_ID, "mdo");
        mockOrgType(OTHER_ORG_ID, "spv");
        assertFalse(validate(OTHER_ORG_ID));
    }

    @Test
    void rejectsWhenOrgTypeIsMissing() {
        mockUser(USER_ORG_ID);
        mockOrgType(USER_ORG_ID, null);
        assertFalse(validate(OTHER_ORG_ID));
    }

    @Test
    void rejectsWhenOrgRecordIsNotFound() {
        mockUser(USER_ORG_ID);
        assertFalse(validate(OTHER_ORG_ID));
    }

    @Test
    void rejectsWhenUserHasNoRootOrg() {
        mockUser(null);
        assertFalse(validate(OTHER_ORG_ID));
        verifyNoInteractions(extendedOrgService, orgHierarchyServiceClient);
    }

    @Test
    void rejectsUnknownUser() {
        assertFalse(validate(OTHER_ORG_ID));
    }

    private boolean validate(String orgId) {
        return Boolean.TRUE.equals(ReflectionTestUtils.invokeMethod(service, "validateUserOrgId", orgId, USER_ID, AUTH_TOKEN));
    }

    private void mockUser(String rootOrgId) {
        Map<String, String> user = new HashMap<>();
        user.put(Constants.ROOT_ORG_ID, rootOrgId);
        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            userInfoMap.put(USER_ID, user);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());
    }

    private void mockHierarchy(String... orgIds) {
        List<Map<String, String>> orgs = Arrays.stream(orgIds)
                .map(orgId -> Collections.singletonMap(Constants.ID, orgId))
                .collect(Collectors.toList());
        when(orgHierarchyServiceClient.fetchMasterData(USER_ORG_ID, AUTH_TOKEN)).thenReturn(orgs);
    }

    private void mockOrgType(String orgId, String orgType) {
        Map<String, Object> org = new HashMap<>();
        org.put(Constants.SB_ORG_TYPE_LOWER, orgType);
        mockOrg(orgId, org);
    }

    private void mockOrg(String orgId, Map<String, Object> org) {
        when(extendedOrgService.getOrgDetailsFromDB(orgId)).thenReturn(org);
    }
}
