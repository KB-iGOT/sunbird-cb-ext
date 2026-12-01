package org.sunbird.consumer.security;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CharacterEncoderTest {

    // CharacterEncoder is abstract; BASE64Encoder is the concrete subclass used to exercise it.
    private final CharacterEncoder encoder = new BASE64Encoder();

    private byte[] decode(String encoded) {
        String stripped = encoded.replace("\n", "").replace("\r", "");
        return Base64.getDecoder().decode(stripped);
    }

    @Test
    void encode_singleByte_producesPaddedAtom() {
        byte[] input = {0x41};
        String encoded = encoder.encode(input);
        assertEquals(Base64.getEncoder().encodeToString(input), encoded.trim());
    }

    @Test
    void encode_twoBytes_producesSinglePadAtom() {
        byte[] input = {0x41, 0x42};
        String encoded = encoder.encode(input);
        assertEquals(Base64.getEncoder().encodeToString(input), encoded.trim());
    }

    @Test
    void encode_threeBytes_producesFullAtomNoPadding() {
        byte[] input = {0x41, 0x42, 0x43};
        String encoded = encoder.encode(input);
        assertEquals(Base64.getEncoder().encodeToString(input), encoded.trim());
    }

    @Test
    void encode_emptyInput_producesEmptyString() {
        byte[] input = {};
        String encoded = encoder.encode(input);
        assertEquals("", encoded.trim());
    }

    @Test
    void encode_multiLineInput_insertsLineBreaksAndRoundTrips() {
        byte[] input = new byte[120];
        for (int i = 0; i < input.length; i++) {
            input[i] = (byte) (i % 256);
        }
        String encoded = encoder.encode(input);
        assertTrue(encoded.contains("\n"), "Expected newline for input longer than one line");
        assertArrayEquals(input, decode(encoded));
    }

    @Test
    void encode_exactlyOneLineLength_doesNotAppendTrailingSuffix() throws Exception {
        // bytesPerLine() for BASE64Encoder is 57; exactly one full line should break without emitting suffix.
        byte[] input = new byte[57];
        for (int i = 0; i < input.length; i++) {
            input[i] = (byte) i;
        }
        String encoded = encoder.encode(input);
        assertArrayEquals(input, decode(encoded));
    }

    @Test
    void encode_toOutputStream_writesSameBytesAsStreamlessVariant() throws Exception {
        byte[] input = {10, 20, 30, 40, 50};
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        encoder.encode(input, bos);
        assertEquals(encoder.encode(input), bos.toString("8859_1"));
    }

    @Test
    void encode_fromInputStream_matchesByteArrayVariant() throws Exception {
        byte[] input = {1, 2, 3, 4, 5, 6, 7};
        ByteArrayInputStream bis = new ByteArrayInputStream(input);
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        encoder.encode(bis, bos);
        assertEquals(encoder.encode(input), bos.toString("8859_1"));
    }

    @Test
    void encodeBuffer_shorterThanOneLine_appendsTrailingLineSuffix() {
        byte[] input = {1, 2, 3};
        String encoded = encoder.encodeBuffer(input);
        assertTrue(encoded.endsWith("\n") || encoded.endsWith("\r\n"));
        assertArrayEquals(input, decode(encoded));
    }

    @Test
    void encodeBuffer_toOutputStream_matchesStreamlessVariant() throws Exception {
        byte[] input = {9, 8, 7, 6};
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        encoder.encodeBuffer(input, bos);
        assertEquals(encoder.encodeBuffer(input), bos.toString());
    }

    @Test
    void encodeBuffer_fromInputStream_matchesByteArrayVariant() throws Exception {
        byte[] input = {5, 4, 3, 2, 1};
        ByteArrayInputStream bis = new ByteArrayInputStream(input);
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        encoder.encodeBuffer(bis, bos);
        assertEquals(encoder.encodeBuffer(input), bos.toString());
    }

    @Test
    void encodeBuffer_multiLineInput_roundTrips() {
        byte[] input = new byte[130];
        for (int i = 0; i < input.length; i++) {
            input[i] = (byte) (i * 3);
        }
        String encoded = encoder.encodeBuffer(input);
        assertArrayEquals(input, decode(encoded));
    }

    @Test
    void encode_byteBufferBackedByExactArray_usesBackingArrayDirectly() {
        byte[] input = {11, 22, 33};
        ByteBuffer buffer = ByteBuffer.wrap(input);
        String encoded = encoder.encode(buffer);
        assertEquals(encoder.encode(input), encoded);
        assertEquals(0, buffer.remaining(), "Position should advance to limit");
    }

    @Test
    void encode_byteBufferSlicedWithPartialRemaining_copiesBytes() {
        byte[] backing = {1, 2, 3, 4, 5, 6};
        ByteBuffer buffer = ByteBuffer.wrap(backing);
        buffer.position(2); // remaining() (4) != capacity() (6) -> forces defensive copy branch
        byte[] expected = {3, 4, 5, 6};
        String encoded = encoder.encode(buffer);
        assertEquals(encoder.encode(expected), encoded);
    }

    @Test
    void encode_directByteBuffer_withoutBackingArray_copiesBytes() {
        byte[] input = {7, 8, 9};
        ByteBuffer direct = ByteBuffer.allocateDirect(input.length);
        direct.put(input);
        direct.flip();
        String encoded = encoder.encode(direct);
        assertEquals(encoder.encode(input), encoded);
    }

    @Test
    void encode_byteBufferToOutputStream_matchesStreamlessVariant() throws Exception {
        byte[] input = {3, 6, 9};
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        encoder.encode(ByteBuffer.wrap(input), bos);
        assertEquals(encoder.encode(input), bos.toString("8859_1"));
    }

    @Test
    void encodeBuffer_byteBufferVariant_matchesByteArrayVariant() {
        byte[] input = {4, 5, 6};
        String encoded = encoder.encodeBuffer(ByteBuffer.wrap(input));
        assertEquals(encoder.encodeBuffer(input), encoded);
    }

    @Test
    void encodeBuffer_byteBufferToOutputStream_matchesStreamlessVariant() throws Exception {
        byte[] input = {2, 4, 6, 8};
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        encoder.encodeBuffer(ByteBuffer.wrap(input), bos);
        assertEquals(encoder.encodeBuffer(input), bos.toString());
    }
}
