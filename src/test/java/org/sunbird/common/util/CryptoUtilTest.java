package org.sunbird.common.util;

import org.junit.jupiter.api.Test;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.interfaces.DSAPublicKey;
import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CryptoUtilTest {

    private static final String ALGORITHM = "SHA256withRSA";
    private static final String PAYLOAD = "sample-payload-for-signing";

    @Test
    void verifyRSASign_validSignature_returnsTrue() throws Exception {
        KeyPair keyPair = generateRsaKeyPair();
        byte[] signatureBytes = signPayload(PAYLOAD, keyPair.getPrivate());

        boolean result = CryptoUtil.verifyRSASign(PAYLOAD, signatureBytes, keyPair.getPublic(), ALGORITHM);

        assertTrue(result);
    }

    @Test
    void verifyRSASign_tamperedPayload_returnsFalse() throws Exception {
        KeyPair keyPair = generateRsaKeyPair();
        byte[] signatureBytes = signPayload(PAYLOAD, keyPair.getPrivate());

        boolean result = CryptoUtil.verifyRSASign("tampered-payload", signatureBytes, keyPair.getPublic(), ALGORITHM);

        assertFalse(result);
    }

    @Test
    void verifyRSASign_invalidAlgorithm_returnsFalse() throws Exception {
        KeyPair keyPair = generateRsaKeyPair();
        byte[] signatureBytes = signPayload(PAYLOAD, keyPair.getPrivate());

        boolean result = CryptoUtil.verifyRSASign(PAYLOAD, signatureBytes, keyPair.getPublic(), "NOT_AN_ALGORITHM");

        assertFalse(result);
    }

    @Test
    void verifyRSASign_invalidKeyType_returnsFalse() throws Exception {
        KeyPair rsaKeyPair = generateRsaKeyPair();
        byte[] signatureBytes = signPayload(PAYLOAD, rsaKeyPair.getPrivate());

        KeyPairGenerator dsaKeyPairGenerator = KeyPairGenerator.getInstance("DSA");
        dsaKeyPairGenerator.initialize(1024);
        PublicKey dsaPublicKey = dsaKeyPairGenerator.generateKeyPair().getPublic();
        assertTrue(dsaPublicKey instanceof DSAPublicKey);

        boolean result = CryptoUtil.verifyRSASign(PAYLOAD, signatureBytes, dsaPublicKey, ALGORITHM);

        assertFalse(result);
    }

    @Test
    void constructor_isPrivateAndInstantiable() throws Exception {
        Constructor<CryptoUtil> constructor = CryptoUtil.class.getDeclaredConstructor();
        assertTrue(Modifier.isPrivate(constructor.getModifiers()));
        constructor.setAccessible(true);
        assertNotNull(constructor.newInstance());
    }

    private KeyPair generateRsaKeyPair() throws Exception {
        KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
        keyPairGenerator.initialize(2048);
        return keyPairGenerator.generateKeyPair();
    }

    private byte[] signPayload(String payload, PrivateKey privateKey) throws Exception {
        Signature signature = Signature.getInstance(ALGORITHM);
        signature.initSign(privateKey);
        signature.update(payload.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        return signature.sign();
    }
}
