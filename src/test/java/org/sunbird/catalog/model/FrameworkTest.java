package org.sunbird.catalog.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Collections;
import java.util.List;

import org.junit.jupiter.api.Test;

class FrameworkTest {

    @Test
    void testGettersAndSetters() {
        Framework framework = new Framework();
        List<Category> categories = Collections.singletonList(new Category());

        framework.setIdentifier("id1");
        framework.setCode("code1");
        framework.setName("name1");
        framework.setDescription("desc1");
        framework.setType("type1");
        framework.setObjectType("objType1");
        framework.setCategories(categories);

        assertEquals("id1", framework.getIdentifier());
        assertEquals("code1", framework.getCode());
        assertEquals("name1", framework.getName());
        assertEquals("desc1", framework.getDescription());
        assertEquals("type1", framework.getType());
        assertEquals("objType1", framework.getObjectType());
        assertEquals(categories, framework.getCategories());
    }
}
