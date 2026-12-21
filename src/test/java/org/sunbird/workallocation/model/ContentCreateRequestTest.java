package org.sunbird.workallocation.model;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ContentCreateRequestTest {

    @Test
    void testAllArgsConstructor() {
        List<String> organisation = Arrays.asList("org1", "org2");
        List<String> createdFor = Arrays.asList("createdFor1");

        ContentCreateRequest request = new ContentCreateRequest("name1", "creator1", "createdBy1", "code1",
                "mimeType1", "contentType1", "primaryCategory1", organisation, createdFor);

        assertEquals("name1", request.getName());
        assertEquals("creator1", request.getCreator());
        assertEquals("createdBy1", request.getCreatedBy());
        assertEquals("code1", request.getCode());
        assertEquals("mimeType1", request.getMimeType());
        assertEquals("contentType1", request.getContentType());
        assertEquals("primaryCategory1", request.getPrimaryCategory());
        assertEquals(organisation, request.getOrganisation());
        assertEquals(createdFor, request.getCreatedFor());
    }

    @Test
    void testNoArgConstructorAndSetters() {
        ContentCreateRequest request = new ContentCreateRequest();
        List<String> organisation = Arrays.asList("org1");
        List<String> createdFor = Arrays.asList("createdFor1");

        request.setName("name1");
        request.setCreator("creator1");
        request.setCreatedBy("createdBy1");
        request.setCode("code1");
        request.setMimeType("mimeType1");
        request.setContentType("contentType1");
        request.setPrimaryCategory("primaryCategory1");
        request.setOrganisation(organisation);
        request.setCreatedFor(createdFor);

        assertEquals("name1", request.getName());
        assertEquals("creator1", request.getCreator());
        assertEquals("createdBy1", request.getCreatedBy());
        assertEquals("code1", request.getCode());
        assertEquals("mimeType1", request.getMimeType());
        assertEquals("contentType1", request.getContentType());
        assertEquals("primaryCategory1", request.getPrimaryCategory());
        assertEquals(organisation, request.getOrganisation());
        assertEquals(createdFor, request.getCreatedFor());
    }
}
