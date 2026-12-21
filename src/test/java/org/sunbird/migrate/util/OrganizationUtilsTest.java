package org.sunbird.migrate.util;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

class OrganizationUtilsTest {

    @Mock private CbExtServerProperties serverConfig;

    private OrganizationUtils organizationUtils;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        organizationUtils = new OrganizationUtils(serverConfig);
        when(serverConfig.getStatus()).thenReturn(1);
        when(serverConfig.getOrgSearchLimit()).thenReturn(100);
    }

    @SuppressWarnings("unchecked")
    @Test
    void generateOrgSearchRequest_defaultFieldsAndNoExtraFilters() {
        Map<String, Object> request = organizationUtils.generateOrgSearchRequest("org1", null, null);

        Map<String, Object> innerRequest = (Map<String, Object>) request.get(Constants.REQUEST);
        Map<String, Object> filters = (Map<String, Object>) innerRequest.get(Constants.FILTERS);

        assertEquals(1, filters.get(Constants.STATUS));
        assertEquals("org1", filters.get(Constants.MINISTRY_OR_STATE_ID));
        assertEquals(Arrays.asList(Constants.CHANNEL, Constants.ID), innerRequest.get(Constants.FIELDS_CONSTANT));
        assertEquals(100, innerRequest.get(Constants.LIMIT));
        assertEquals(0, innerRequest.get(Constants.OFFSET));
    }

    @SuppressWarnings("unchecked")
    @Test
    void generateOrgSearchRequest_customFieldsAndExtraFiltersMerged() {
        List<String> fields = Arrays.asList("identifier", "orgName");
        Map<String, Object> extraFilters = new HashMap<>();
        extraFilters.put("isRootOrg", true);

        Map<String, Object> request = organizationUtils.generateOrgSearchRequest("org2", fields, extraFilters);

        Map<String, Object> innerRequest = (Map<String, Object>) request.get(Constants.REQUEST);
        Map<String, Object> filters = (Map<String, Object>) innerRequest.get(Constants.FILTERS);

        assertEquals(fields, innerRequest.get(Constants.FIELDS_CONSTANT));
        assertEquals(Boolean.TRUE, filters.get("isRootOrg"));
        assertEquals("org2", filters.get(Constants.MINISTRY_OR_STATE_ID));
    }

    @SuppressWarnings("unchecked")
    @Test
    void generateOrgSearchRequest_emptyFieldsAndEmptyExtraFiltersUsesDefaults() {
        Map<String, Object> request = organizationUtils.generateOrgSearchRequest("org3", Collections.emptyList(), Collections.emptyMap());

        Map<String, Object> innerRequest = (Map<String, Object>) request.get(Constants.REQUEST);
        Map<String, Object> filters = (Map<String, Object>) innerRequest.get(Constants.FILTERS);

        assertEquals(Arrays.asList(Constants.CHANNEL, Constants.ID), innerRequest.get(Constants.FIELDS_CONSTANT));
        assertTrue(filters.containsKey(Constants.STATUS));
        assertTrue(filters.containsKey(Constants.MINISTRY_OR_STATE_ID));
    }
}
