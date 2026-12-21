package org.sunbird.consumer.security;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;

class BASE64EncoderTest {

    private final BASE64Encoder encoder = new BASE64Encoder();

    private int invokeBytesPerAtom() throws Exception {
        Method m = BASE64Encoder.class.getDeclaredMethod("bytesPerAtom");
        m.setAccessible(true);
        return (int) m.invoke(encoder);
    }

    private int invokeBytesPerLine() throws Exception {
        Method m = BASE64Encoder.class.getDeclaredMethod("bytesPerLine");
        m.setAccessible(true);
        return (int) m.invoke(encoder);
    }

    private String invokeEncodeAtom(byte[] data, int offset, int len) throws Exception {
        Method m = BASE64Encoder.class.getDeclaredMethod(
                "encodeAtom", java.io.OutputStream.class, byte[].class, int.class, int.class);
        m.setAccessible(true);
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        m.invoke(encoder, bos, data, offset, len);
        return bos.toString("8859_1");
    }

    @Test
    void bytesPerAtom_isThree() throws Exception {
        assertEquals(3, invokeBytesPerAtom());
    }

    @Test
    void bytesPerLine_is57() throws Exception {
        assertEquals(57, invokeBytesPerLine());
    }

    @Test
    void encodeAtom_lengthOne_padsWithTwoEquals() throws Exception {
        String result = invokeEncodeAtom(new byte[]{0x41}, 0, 1);
        assertEquals("QQ==", result);
    }

    @Test
    void encodeAtom_lengthTwo_padsWithOneEquals() throws Exception {
        String result = invokeEncodeAtom(new byte[]{0x41, 0x42}, 0, 2);
        assertEquals("QUI=", result);
    }

    @Test
    void encodeAtom_lengthThree_noPadding() throws Exception {
        String result = invokeEncodeAtom(new byte[]{0x41, 0x42, 0x43}, 0, 3);
        assertEquals("QUJD", result);
    }

    @Test
    void encodeAtom_withNonZeroOffset_readsCorrectSlice() throws Exception {
        String result = invokeEncodeAtom(new byte[]{0x00, 0x41, 0x42, 0x43}, 1, 3);
        assertEquals("QUJD", result);
    }

    @Test
    void encode_delegatesThroughParentCharacterEncoder() {
        byte[] input = {1, 2, 3, 4};
        String encoded = encoder.encode(input);
        assertEquals("AQIDBA==", encoded.trim());
    }
}
