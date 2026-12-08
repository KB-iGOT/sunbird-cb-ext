package org.sunbird.core.config;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PropertiesConfigTest {

    @Test
    void gettersAndSetters_roundTripValues() {
        PropertiesConfig config = new PropertiesConfig();

        config.setLmsServiceHost("lmsHost");
        config.setLmsUserSearchEndPoint("lmsSearch");
        config.setHubRootOrg("hubOrg");
        config.setNotifyServiceHost("notifyHost");
        config.setNotifyServicePath("notifyPath");
        config.setNotificationEmailTemplate("emailTemplate");
        config.setSupportEmail("support@example.com");
        config.setAttendanceNotificationMailBody("attendanceBody");
        config.setHierarchyStoreKeyspaceName("keyspace");
        config.setCbplanContentRequestTemplate("cbplanTemplate");
        config.setNotificationAsyncPath("asyncPath");

        assertEquals("lmsHost", config.getLmsServiceHost());
        assertEquals("lmsSearch", config.getLmsUserSearchEndPoint());
        assertEquals("hubOrg", config.getHubRootOrg());
        assertEquals("notifyHost", config.getNotifyServiceHost());
        assertEquals("notifyPath", config.getNotifyServicePath());
        assertEquals("emailTemplate", config.getNotificationEmailTemplate());
        assertEquals("support@example.com", config.getSupportEmail());
        assertEquals("attendanceBody", config.getAttendanceNotificationMailBody());
        assertEquals("keyspace", config.getHierarchyStoreKeyspaceName());
        assertEquals("cbplanTemplate", config.getCbplanContentRequestTemplate());
        assertEquals("asyncPath", config.getNotificationAsyncPath());
    }
}
