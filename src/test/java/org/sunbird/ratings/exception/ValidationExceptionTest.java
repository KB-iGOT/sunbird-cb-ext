package org.sunbird.ratings.exception;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ValidationExceptionTest {

    @Test
    void testSingleArgConstructor() {
        List<String> messages = Arrays.asList("error1", "error2");
        ValidationException exception = new ValidationException(messages);

        assertEquals(messages.toString(), exception.getMessage());
        assertEquals("Validation Exception occurred with these details :", exception.getCode());
        assertEquals(0, exception.getResponseCode());
    }

    @Test
    void testTwoArgConstructor() {
        List<String> messages = Arrays.asList("error3");
        ValidationException exception = new ValidationException(messages, 400);

        assertEquals(messages.toString(), exception.getMessage());
        assertEquals(400, exception.getResponseCode());
    }

    @Test
    void testSettersAndToString() {
        List<String> messages = Arrays.asList("error4");
        ValidationException exception = new ValidationException(messages, 500);

        exception.setCode("custom code");
        exception.setResponseCode(500);
        exception.setMessage(messages);

        assertEquals("custom code", exception.getCode());
        assertEquals(500, exception.getResponseCode());
        assertTrue(exception.toString().contains("custom code"));
        assertTrue(exception.toString().contains("500"));
    }
}
