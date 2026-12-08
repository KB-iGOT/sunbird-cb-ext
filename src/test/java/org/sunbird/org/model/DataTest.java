package org.sunbird.org.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DataTest {

    @Test
    void testGettersAndSetters() {
        Data data = new Data();

        data.setUpdatedBy("updater1");
        data.setCreatedBy("creator1");
        data.setSearchTags("tag1,tag2");
        data.setDesignation("designation1");
        data.setId("id1");
        data.setUpdatedOn("2024-01-01");
        data.setCreatedOn("2023-01-01");
        data.setVersion("1.0");
        data.setStatus("ACTIVE");

        assertEquals("updater1", data.getUpdatedBy());
        assertEquals("creator1", data.getCreatedBy());
        assertEquals("tag1,tag2", data.getSearchTags());
        assertEquals("designation1", data.getDesignation());
        assertEquals("id1", data.getId());
        assertEquals("2024-01-01", data.getUpdatedOn());
        assertEquals("2023-01-01", data.getCreatedOn());
        assertEquals("1.0", data.getVersion());
        assertEquals("ACTIVE", data.getStatus());
    }
}
