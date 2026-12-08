package org.sunbird.core.exception;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class InvalidDataInputExceptionTest {

    @Test
    void testCodeAndParamsConstructor() {
        Object[] params = new Object[] {"param1", "param2"};
        InvalidDataInputException exception = new InvalidDataInputException("ERR_CODE", params);

        assertEquals("ERR_CODE", exception.getCode());
        assertArrayEquals(params, exception.getParams());
        assertNull(exception.getMessage());
    }

    @Test
    void testCodeOnlyConstructor() {
        InvalidDataInputException exception = new InvalidDataInputException("ERR_CODE_2");

        assertEquals("ERR_CODE_2", exception.getCode());
        assertEquals("ERR_CODE_2", exception.getMessage());
    }

    @Test
    void testCodeAndCauseConstructor() {
        Throwable cause = new RuntimeException("root cause");
        InvalidDataInputException exception = new InvalidDataInputException("ERR_CODE_3", cause);

        assertEquals("ERR_CODE_3", exception.getCode());
        assertEquals("ERR_CODE_3", exception.getMessage());
        assertSame(cause, exception.getCause());
    }

    @Test
    void testSettersForCodeAndParams() {
        InvalidDataInputException exception = new InvalidDataInputException("ERR_CODE");
        Object[] params = new Object[] {"a", "b"};

        exception.setCode("NEW_CODE");
        exception.setParams(params);

        assertEquals("NEW_CODE", exception.getCode());
        assertArrayEquals(params, exception.getParams());
    }
}
