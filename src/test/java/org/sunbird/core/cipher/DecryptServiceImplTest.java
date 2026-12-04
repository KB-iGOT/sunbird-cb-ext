package org.sunbird.core.cipher;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sunbird.common.util.Constants;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import javax.crypto.Cipher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DecryptServiceImplTest {

    private static final String CIPHER_PASSWORD = "password";

    private SecretKeySpec secretKeySpec;
    private DecryptServiceImpl decryptService;

    @BeforeEach
    void setUp() {
        secretKeySpec = new SecretKeySpec();
        secretKeySpec.postConstruct();
        decryptService = new DecryptServiceImpl(secretKeySpec);
        setField("sbChiperPassword", CIPHER_PASSWORD);
        setField("userStorePath", "/tmp");
    }

    private void setField(String name, Object value) {
        try {
            Field field = DecryptServiceImpl.class.getDeclaredField(name);
            field.setAccessible(true);
            field.set(decryptService, value);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private void invokePostConstruct(DecryptServiceImpl target) throws Exception {
        Method method = DecryptServiceImpl.class.getDeclaredMethod("postConstruct");
        method.setAccessible(true);
        method.invoke(target);
    }

    private String encryptLayer(Cipher cipher, String plain) throws Exception {
        byte[] encrypted = cipher.doFinal((CIPHER_PASSWORD + plain).getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(encrypted);
    }

    private String buildEncryptedValue(String actualValue) throws Exception {
        Cipher encryptCipher = Cipher.getInstance(Constants.CIPHER_ALGORITHM);
        encryptCipher.init(Cipher.ENCRYPT_MODE, secretKeySpec);

        String layerOne = encryptLayer(encryptCipher, actualValue);
        String layerTwo = encryptLayer(encryptCipher, layerOne);
        return encryptLayer(encryptCipher, layerTwo);
    }

    @Test
    void decryptStringReturnsOriginalValueAfterThreeLayerRoundTrip() throws Exception {
        invokePostConstruct(decryptService);

        String actualValue = "user@example.com";
        String encryptedValue = buildEncryptedValue(actualValue);

        String decrypted = decryptService.decryptString(encryptedValue);

        assertEquals(actualValue, decrypted);
    }

    @Test
    void decryptStringTrimsWhitespaceBeforeDecrypting() throws Exception {
        invokePostConstruct(decryptService);

        String actualValue = "9876543210";
        String encryptedValue = buildEncryptedValue(actualValue);

        String decrypted = decryptService.decryptString("  " + encryptedValue + "  ");

        assertEquals(actualValue, decrypted);
    }

    @Test
    void decryptStringReturnsNullForNullInput() {
        assertNull(decryptService.decryptString(null));
    }

    @Test
    void decryptStringReturnsNullWhenDecryptionFails() throws Exception {
        invokePostConstruct(decryptService);

        assertNull(decryptService.decryptString("not-a-valid-cipher-text-value!!!"));
    }

    @Test
    void postConstructLogsErrorWhenCipherInitializationFails() throws Exception {
        SecretKeySpec invalidKeySpec = mock(SecretKeySpec.class);
        when(invalidKeySpec.getAlgorithm()).thenReturn(Constants.CIPHER_ALGORITHM);
        when(invalidKeySpec.getEncoded()).thenReturn(new byte[] {1, 2, 3});

        DecryptServiceImpl faultyService = new DecryptServiceImpl(invalidKeySpec);
        invokePostConstruct(faultyService);

        assertNull(faultyService.decryptString("anything"));
    }
}
