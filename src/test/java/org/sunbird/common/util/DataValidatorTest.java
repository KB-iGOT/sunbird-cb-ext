package org.sunbird.common.util;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DataValidatorTest {

    @Test
    void isStringEmptyShouldReturnTrueForNull() {
        assertTrue(DataValidator.isStringEmpty(null));
    }

    @Test
    void isStringEmptyShouldReturnTrueForEmptyString() {
        assertTrue(DataValidator.isStringEmpty(""));
    }

    @Test
    void isStringEmptyShouldReturnFalseForNonEmptyString() {
        assertFalse(DataValidator.isStringEmpty("value"));
    }

    @Test
    void isCollectionEmptyShouldReturnTrueForNullList() {
        assertTrue(DataValidator.isCollectionEmpty((List<?>) null));
    }

    @Test
    void isCollectionEmptyShouldReturnTrueForEmptyList() {
        assertTrue(DataValidator.isCollectionEmpty(Collections.emptyList()));
    }

    @Test
    void isCollectionEmptyShouldReturnFalseForNonEmptyList() {
        List<String> list = new ArrayList<>();
        list.add("item");
        assertFalse(DataValidator.isCollectionEmpty(list));
    }

    @Test
    void isCollectionEmptyShouldReturnTrueForNullIterable() {
        assertTrue(DataValidator.isCollectionEmpty((Iterable<?>) null));
    }

    @Test
    void isCollectionEmptyShouldReturnTrueForEmptyIterable() {
        Iterable<String> emptyIterable = Collections::emptyIterator;
        assertTrue(DataValidator.isCollectionEmpty(emptyIterable));
    }

    @Test
    void isCollectionEmptyShouldReturnFalseForNonEmptyIterable() {
        Iterable<String> iterable = Collections.singletonList("item");
        assertFalse(DataValidator.isCollectionEmpty(iterable));
    }
}
