package org.sunbird.core.cipher;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PushbackInputStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BASE64DecoderTest {

    @Test
    void bytesPerAtomReturnsFour() {
        assertEquals(4, new BASE64Decoder().bytesPerAtom());
    }

    @Test
    void bytesPerLineReturnsSeventyTwo() {
        assertEquals(72, new BASE64Decoder().bytesPerLine());
    }

    static Stream<Arguments> decodeBufferCases() {
        return Stream.of(
                Arguments.of("SGVs", "Hel"),
                Arguments.of("SGVsbG8=", "Hello"),
                Arguments.of("SA==", "H"),
                Arguments.of("SGVs\nbG8=", "Hello"),
                // 5 chars = one full atom ("SGVs" -> "Hel") plus a single leftover char,
                // which triggers the "Not enough bytes for an atom" IOException internally
                // (rem < 2) - caught by the outer decodeBuffer loop, so decoding ends early
                // but does not throw.
                Arguments.of("SGVsb", "Hel")
        );
    }

    @ParameterizedTest
    @MethodSource("decodeBufferCases")
    void decodeBufferStringDecodesExpectedBytes(String input, String expected) throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        byte[] result = decoder.decodeBuffer(input);
        assertArrayEquals(expected.getBytes(), result);
    }

    @Test
    void decodeBufferToByteBufferFromString() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        assertEquals("Hel", new String(decoder.decodeBufferToByteBuffer("SGVs").array()));
    }

    @Test
    void decodeBufferToByteBufferFromInputStream() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayInputStream in = new ByteArrayInputStream("SGVs".getBytes());
        assertEquals("Hel", new String(decoder.decodeBufferToByteBuffer(in).array()));
    }

    // ---------- direct decodeAtom tests (protected, same-package access) ----------

    private PushbackInputStream pushback(String s) {
        return new PushbackInputStream(new ByteArrayInputStream(s.getBytes()));
    }

    @Test
    void decodeAtomRemFourWritesThreeBytes() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        decoder.decodeAtom(pushback("SGVs"), out, 4);
        assertArrayEquals("Hel".getBytes(), out.toByteArray());
    }

    static Stream<Arguments> decodeAtomRemSizeCases() {
        return Stream.of(
                Arguments.of("SGV", 3, 2),
                Arguments.of("SG", 2, 1),
                // 4 chars supplied, but the 4th is '=' so rem is internally reduced to 3
                Arguments.of("SGV=", 4, 2),
                // 4 chars supplied, 3rd and 4th are '=' so rem is reduced to 2
                Arguments.of("SG==", 4, 1)
        );
    }

    @ParameterizedTest
    @MethodSource("decodeAtomRemSizeCases")
    void decodeAtomWritesExpectedByteCount(String input, int rem, int expectedSize) throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        decoder.decodeAtom(pushback(input), out, rem);
        assertEquals(expectedSize, out.size());
    }

    @Test
    void decodeAtomSkipsLeadingNewlinesAndCarriageReturns() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        decoder.decodeAtom(pushback("\r\nSGVs"), out, 4);
        assertArrayEquals("Hel".getBytes(), out.toByteArray());
    }

    static Stream<Arguments> decodeAtomThrowsCases() {
        return Stream.of(
                Arguments.of("S", 1),
                // Only newlines in the stream, then EOF - the do-while loop skipping
                // '\n'/'\r' runs out of data and hits the i == -1 branch.
                Arguments.of("\n\r\n", 4),
                // One real byte is read into decode_buffer[0], then the stream ends,
                // so readFully(...) for the remaining 3 bytes returns -1.
                Arguments.of("S", 4)
        );
    }

    @ParameterizedTest
    @MethodSource("decodeAtomThrowsCases")
    void decodeAtomThrowsOnInsufficientInput(String input, int rem) {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertThrows(IOException.class, () -> decoder.decodeAtom(pushback(input), out, rem));
    }
}
