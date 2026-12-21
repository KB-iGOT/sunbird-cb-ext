package org.sunbird.common.util;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.sunbird.common.model.KeyData;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PublicKey;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class KeyManagerTest {

    private String originalBasePath;

    @BeforeEach
    void setUp() {
        originalBasePath = PropertiesCache.getInstance().getProperty(Constants.ACCESS_TOKEN_PUBLICKEY_BASEPATH);
    }

    @AfterEach
    void tearDown() {
        PropertiesCache.getInstance().saveConfigProperty(Constants.ACCESS_TOKEN_PUBLICKEY_BASEPATH, originalBasePath);
    }

    private String pemEncode(PublicKey publicKey) {
        String base64 = Base64.getEncoder().encodeToString(publicKey.getEncoded());
        return "-----BEGIN PUBLIC KEY-----\n" + base64 + "\n-----END PUBLIC KEY-----\n";
    }

    @Test
    void loadPublicKeyParsesValidPemEncodedKey() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        KeyPair keyPair = generator.generateKeyPair();

        PublicKey parsed = KeyManager.loadPublicKey(pemEncode(keyPair.getPublic()));

        assertNotNull(parsed);
        assertArrayEquals(keyPair.getPublic().getEncoded(), parsed.getEncoded());
    }

    @Test
    void loadPublicKeyThrowsForGarbageContent() {
        assertThrows(Exception.class, () -> KeyManager.loadPublicKey("not-a-valid-key"));
    }

    @Test
    void initPopulatesKeyMapFromValidKeyFilesAndSkipsInvalidOnes(@TempDir Path tempDir) throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        KeyPair keyPair = generator.generateKeyPair();

        Path validKeyFile = tempDir.resolve("valid-key.pem");
        Files.write(validKeyFile, pemEncode(keyPair.getPublic()).getBytes(StandardCharsets.UTF_8));

        Path invalidKeyFile = tempDir.resolve("invalid-key.pem");
        Files.write(invalidKeyFile, "garbage-content".getBytes(StandardCharsets.UTF_8));

        PropertiesCache.getInstance().saveConfigProperty(Constants.ACCESS_TOKEN_PUBLICKEY_BASEPATH,
                tempDir.toAbsolutePath().toString());

        KeyManager keyManager = new KeyManager();
        assertDoesNotThrow(keyManager::init);

        KeyData validKeyData = keyManager.getPublicKey("valid-key.pem");
        assertNotNull(validKeyData);
        assertEquals("valid-key.pem", validKeyData.getKeyId());

        KeyData invalidKeyData = keyManager.getPublicKey("invalid-key.pem");
        assertNull(invalidKeyData);
    }

    @Test
    void initWithoutErrorsProducesNoFailureEvenWhenDirectoryEmpty(@TempDir Path emptyDir) {
        PropertiesCache.getInstance().saveConfigProperty(Constants.ACCESS_TOKEN_PUBLICKEY_BASEPATH,
                emptyDir.toAbsolutePath().toString());
        KeyManager keyManager = new KeyManager();
        assertDoesNotThrow(keyManager::init);
    }

    @Test
    void initLogsAndSwallowsExceptionWhenBasePathDoesNotExist() {
        PropertiesCache.getInstance().saveConfigProperty(Constants.ACCESS_TOKEN_PUBLICKEY_BASEPATH,
                "/this/path/definitely/does/not/exist/" + System.nanoTime());

        KeyManager keyManager = new KeyManager();
        assertDoesNotThrow(keyManager::init);
    }

    @Test
    void getPublicKeyReturnsNullForUnknownKeyId() {
        KeyManager keyManager = new KeyManager();
        assertNull(keyManager.getPublicKey("unknown-key-id-" + System.nanoTime()));
    }
}
