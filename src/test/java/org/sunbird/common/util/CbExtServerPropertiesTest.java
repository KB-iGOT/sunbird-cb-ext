package org.sunbird.common.util;

import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CbExtServerPropertiesTest {

    @Test
    void orgHierarchyServiceProperties_returnConfiguredValues() {
        CbExtServerProperties serverConfig = new CbExtServerProperties();
        ReflectionTestUtils.setField(serverConfig, "orgHierarchyServiceUrl", "http://localhost:8888");
        ReflectionTestUtils.setField(serverConfig, "orgHierarchyServiceCompletePath", "/org/v2/hierarchy");

        assertEquals("http://localhost:8888", serverConfig.getOrgHierarchyServiceUrl());
        assertEquals("/org/v2/hierarchy", serverConfig.getOrgHierarchyServiceCompletePath());
    }

    @Test
    void getOrgTypeFieldNames_commaSeparatedConfig_returnsParsedList() {
        CbExtServerProperties serverConfig = new CbExtServerProperties();
        ReflectionTestUtils.setField(serverConfig, "orgTypeFieldName", "sborgtype,ministryorstatetype");

        assertEquals(Arrays.asList("sborgtype", "ministryorstatetype"), serverConfig.getOrgTypeFieldNames());
    }
}
