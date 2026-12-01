package org.sunbird.consumer.security;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.util.CbExtServerProperties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.when;

class EncryptionServiceTest {

    @Mock
    private CbExtServerProperties serverProperties;

    private EncryptionService encryptionService;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        encryptionService = new EncryptionService();
        java.lang.reflect.Field field = EncryptionService.class.getDeclaredField("serverProperties");
        field.setAccessible(true);
        field.set(encryptionService, serverProperties);
    }

    @Test
    void encryptData_withValidInput_returnsNonEmptyEncodedString() {
        when(serverProperties.getPublicAssessmentEncryptionKey()).thenReturn("encKey123");

        String encrypted = encryptionService.encryptData("user@example.com");

        assertNotNull(encrypted);
        assertNotEquals("", encrypted);
        assertNotEquals("user@example.com", encrypted);
    }

    @Test
    void encryptData_isDeterministicForSameInputAndKey() {
        when(serverProperties.getPublicAssessmentEncryptionKey()).thenReturn("encKey123");

        String first = encryptionService.encryptData("same-value");
        String second = encryptionService.encryptData("same-value");

        assertEquals(first, second);
    }

    @Test
    void encryptData_differentInputs_produceDifferentCipherText() {
        when(serverProperties.getPublicAssessmentEncryptionKey()).thenReturn("encKey123");

        String first = encryptionService.encryptData("value-one");
        String second = encryptionService.encryptData("value-two");

        assertNotEquals(first, second);
    }

    @Test
    void encryptData_differentKeys_produceDifferentCipherTextForSameInput() {
        when(serverProperties.getPublicAssessmentEncryptionKey()).thenReturn("keyA");
        String withKeyA = encryptionService.encryptData("same-input");

        when(serverProperties.getPublicAssessmentEncryptionKey()).thenReturn("keyB");
        String withKeyB = encryptionService.encryptData("same-input");

        assertNotEquals(withKeyA, withKeyB);
    }

    @Test
    void encryptData_emptyValue_stillReturnsEncodedResult() {
        when(serverProperties.getPublicAssessmentEncryptionKey()).thenReturn("encKey123");

        String encrypted = encryptionService.encryptData("");

        assertNotNull(encrypted);
        assertNotEquals("", encrypted);
    }
}
