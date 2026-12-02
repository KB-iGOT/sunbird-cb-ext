package org.sunbird.core.cipher;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sunbird.common.util.Constants;

import java.lang.reflect.Field;

import javax.crypto.SecretKey;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SecretKeySpecTest {

    private SecretKeySpec spec;

    @BeforeEach
    void setUp() {
        spec = new SecretKeySpec();
        spec.postConstruct();
    }

    private void setAlgorithm(SecretKeySpec target, String algorithm) throws Exception {
        Field field = SecretKeySpec.class.getDeclaredField("algorithm");
        field.setAccessible(true);
        field.set(target, algorithm);
    }

    @Test
    void postConstructInitializesKeyAndAlgorithm() {
        assertEquals(Constants.CIPHER_ALGORITHM, spec.getAlgorithm());
        assertArrayEquals(Constants.CIPHER_KEY, spec.getEncoded());
    }

    @Test
    void getFormatReturnsRaw() {
        assertEquals("RAW", spec.getFormat());
    }

    @Test
    void getEncodedReturnsClonedArray() {
        byte[] encoded = spec.getEncoded();
        assertArrayEquals(Constants.CIPHER_KEY, encoded);
    }

    @Test
    void hashCodeUsesAlgorithmLowercaseBranchForNonTripleDes() {
        int hash = spec.hashCode();
        int expected = 0;
        byte[] key = Constants.CIPHER_KEY;
        for (int i = 1; i < key.length; ++i) {
            expected += key[i] * i;
        }
        expected ^= Constants.CIPHER_ALGORITHM.toLowerCase(java.util.Locale.ENGLISH).hashCode();
        assertEquals(expected, hash);
    }

    @Test
    void hashCodeUsesTripleDesBranchWhenAlgorithmIsTripleDes() throws Exception {
        setAlgorithm(spec, "TripleDES");
        int hash = spec.hashCode();
        int expected = 0;
        byte[] key = Constants.CIPHER_KEY;
        for (int i = 1; i < key.length; ++i) {
            expected += key[i] * i;
        }
        expected ^= "desede".hashCode();
        assertEquals(expected, hash);
    }

    @Test
    void equalsReturnsTrueForSameInstance() {
        assertTrue(spec.equals(spec));
    }

    @Test
    void equalsReturnsFalseForNonSecretKeyInstance() {
        assertFalse(spec.equals("not a secret key"));
    }

    @Test
    void equalsReturnsFalseForNullObject() {
        assertFalse(spec.equals(null));
    }

    @Test
    void equalsReturnsTrueForMatchingAlgorithmAndKey() {
        SecretKeySpec other = new SecretKeySpec();
        other.postConstruct();
        assertTrue(spec.equals(other));
        assertTrue(other.equals(spec));
    }

    @Test
    void equalsReturnsFalseForDifferentAlgorithm() throws Exception {
        SecretKeySpec other = new SecretKeySpec();
        other.postConstruct();
        setAlgorithm(other, "DES");
        assertFalse(spec.equals(other));
    }

    @Test
    void equalsReturnsTrueForTripleDesAndDesedeAliasing() throws Exception {
        SecretKeySpec tripleDes = new SecretKeySpec();
        tripleDes.postConstruct();
        setAlgorithm(tripleDes, "TripleDES");

        SecretKey desede = org.mockito.Mockito.mock(SecretKey.class);
        org.mockito.Mockito.when(desede.getAlgorithm()).thenReturn("DESede");
        org.mockito.Mockito.when(desede.getEncoded()).thenReturn(Constants.CIPHER_KEY.clone());

        assertTrue(tripleDes.equals(desede));
    }

    @Test
    void equalsReturnsFalseWhenKeyBytesDiffer() throws Exception {
        SecretKey other = org.mockito.Mockito.mock(SecretKey.class);
        org.mockito.Mockito.when(other.getAlgorithm()).thenReturn(Constants.CIPHER_ALGORITHM);
        org.mockito.Mockito.when(other.getEncoded()).thenReturn(new byte[] {1, 2, 3});
        assertFalse(spec.equals(other));
    }
}
