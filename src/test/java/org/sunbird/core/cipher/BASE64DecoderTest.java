package org.sunbird.core.cipher;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PushbackInputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BASE64DecoderTest {

    @Test
    void bytesPerAtomReturnsFour() {
        assertEquals(4, new BASE64Decoder().bytesPerAtom());
    }

    @Test
    void bytesPerLineReturnsSeventyTwo() {
        assertEquals(72, new BASE64Decoder().bytesPerLine());
    }

    @Test
    void decodeBufferStringFullAtomNoPadding() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        byte[] result = decoder.decodeBuffer("SGVs");
        assertArrayEquals("Hel".getBytes(), result);
    }

    @Test
    void decodeBufferStringWithSinglePadding() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        byte[] result = decoder.decodeBuffer("SGVsbG8=");
        assertArrayEquals("Hello".getBytes(), result);
    }

    @Test
    void decodeBufferStringWithDoublePadding() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        byte[] result = decoder.decodeBuffer("SA==");
        assertArrayEquals("H".getBytes(), result);
    }

    @Test
    void decodeBufferStringWithEmbeddedNewlines() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        byte[] result = decoder.decodeBuffer("SGVs\nbG8=");
        assertArrayEquals("Hello".getBytes(), result);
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

    @Test
    void decodeBufferStringWithTrailingPartialAtomStopsGracefully() throws IOException {
        // 5 chars = one full atom ("SGVs" -> "Hel") plus a single leftover char,
        // which triggers the "Not enough bytes for an atom" IOException internally
        // (rem < 2) - caught by the outer decodeBuffer loop, so decoding ends early
        // but does not throw.
        BASE64Decoder decoder = new BASE64Decoder();
        byte[] result = decoder.decodeBuffer("SGVsb");
        assertArrayEquals("Hel".getBytes(), result);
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

    @Test
    void decodeAtomRemThreeWritesTwoBytes() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        decoder.decodeAtom(pushback("SGV"), out, 3);
        assertTrue(out.size() == 2);
    }

    @Test
    void decodeAtomRemTwoWritesOneByte() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        decoder.decodeAtom(pushback("SG"), out, 2);
        assertEquals(1, out.size());
    }

    @Test
    void decodeAtomWithPaddingAtPositionThreeReducesRemToThree() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        // 4 chars supplied, but the 4th is '=' so rem is internally reduced to 3
        decoder.decodeAtom(pushback("SGV="), out, 4);
        assertEquals(2, out.size());
    }

    @Test
    void decodeAtomWithPaddingAtPositionTwoReducesRemToTwo() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        // 4 chars supplied, 3rd and 4th are '=' so rem is reduced to 2
        decoder.decodeAtom(pushback("SG=="), out, 4);
        assertEquals(1, out.size());
    }

    @Test
    void decodeAtomSkipsLeadingNewlinesAndCarriageReturns() throws IOException {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        decoder.decodeAtom(pushback("\r\nSGVs"), out, 4);
        assertArrayEquals("Hel".getBytes(), out.toByteArray());
    }

    @Test
    void decodeAtomThrowsWhenRemLessThanTwo() {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertThrows(IOException.class, () -> decoder.decodeAtom(pushback("S"), out, 1));
    }

    @Test
    void decodeAtomThrowsWhenStreamExhaustedWhileSkippingNewlines() {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        // Only newlines in the stream, then EOF - the do-while loop skipping
        // '\n'/'\r' runs out of data and hits the i == -1 branch.
        assertThrows(IOException.class, () -> decoder.decodeAtom(pushback("\n\r\n"), out, 4));
    }

    @Test
    void decodeAtomThrowsWhenReadFullyRunsOutOfData() {
        BASE64Decoder decoder = new BASE64Decoder();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        // One real byte is read into decode_buffer[0], then the stream ends,
        // so readFully(...) for the remaining 3 bytes returns -1.
        assertThrows(IOException.class, () -> decoder.decodeAtom(pushback("S"), out, 4));
    }
}
