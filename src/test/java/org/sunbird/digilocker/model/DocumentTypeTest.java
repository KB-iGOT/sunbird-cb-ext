package org.sunbird.digilocker.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class DocumentTypeTest {

    @Test
    void getValueForKey_knownKey_returnsValue() {
        assertEquals("Course Completion Certificate", DocumentType.getValueForKey("OUCER"));
    }

    @Test
    void getValueForKey_unknownKey_returnsNull() {
        assertNull(DocumentType.getValueForKey("UNKNOWN_KEY"));
    }

    @Test
    void getValueForKey_nullKey_returnsNull() {
        assertNull(DocumentType.getValueForKey(null));
    }

    @Test
    void getValue_returnsUnderlyingValue() {
        assertEquals("Course Completion Certificate", DocumentType.OUCER.getValue());
    }
}
