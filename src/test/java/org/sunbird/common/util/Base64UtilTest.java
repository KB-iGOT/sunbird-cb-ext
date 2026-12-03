package org.sunbird.common.util;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises Base64Util's public encode/decode API as well as its package-private
 * Encoder/Decoder state machines directly (this test lives in the same package),
 * covering the fast path, the slow per-byte state machine, padding/newline/URL-safe
 * flag combinations, and the various "bad base-64" error states.
 */
class Base64UtilTest {

    // ---------- round trips across lengths ----------

    @Test
    void roundTripZeroLength() {
        assertRoundTrip(new byte[0], Base64Util.DEFAULT);
    }

    @Test
    void roundTripOneByte() {
        assertRoundTrip(new byte[]{0x5A}, Base64Util.DEFAULT);
    }

    @Test
    void roundTripTwoBytes() {
        assertRoundTrip(new byte[]{0x5A, (byte) 0xAB}, Base64Util.DEFAULT);
    }

    @Test
    void roundTripThreeBytes() {
        assertRoundTrip(new byte[]{0x5A, (byte) 0xAB, 0x10}, Base64Util.DEFAULT);
    }

    @Test
    void roundTripFourBytes() {
        assertRoundTrip(new byte[]{0x01, 0x02, 0x03, 0x04}, Base64Util.DEFAULT);
    }

    @Test
    void roundTripMultiLineInput() {
        byte[] input = new byte[200];
        for (int i = 0; i < input.length; i++) {
            input[i] = (byte) (i * 7);
        }
        assertRoundTrip(input, Base64Util.DEFAULT);
    }

    private void assertRoundTrip(byte[] input, int flags) {
        byte[] encoded = Base64Util.encode(input, flags);
        byte[] decoded = Base64Util.decode(encoded, flags);
        assertArrayEquals(input, decoded);
    }

    // ---------- padding flag ----------

    @Test
    void noPaddingOmitsEqualsForRemainderOne() {
        byte[] input = {0x01};
        String s = Base64Util.encodeToString(input, Base64Util.NO_PADDING | Base64Util.NO_WRAP);
        assertFalse(s.contains("="));
        assertArrayEquals(input, Base64Util.decode(s, Base64Util.NO_PADDING | Base64Util.NO_WRAP));
    }

    @Test
    void defaultIncludesDoublePaddingForRemainderOne() {
        byte[] input = {0x01};
        String s = Base64Util.encodeToString(input, Base64Util.NO_WRAP);
        assertTrue(s.endsWith("=="));
    }

    @Test
    void defaultIncludesSinglePaddingForRemainderTwo() {
        byte[] input = {0x01, 0x02};
        String s = Base64Util.encodeToString(input, Base64Util.NO_WRAP);
        assertTrue(s.endsWith("="));
        assertFalse(s.endsWith("=="));
    }

    @Test
    void noPaddingOmitsEqualsForRemainderTwo() {
        byte[] input = {0x01, 0x02};
        String s = Base64Util.encodeToString(input, Base64Util.NO_PADDING | Base64Util.NO_WRAP);
        assertFalse(s.contains("="));
        assertArrayEquals(input, Base64Util.decode(s, Base64Util.NO_PADDING | Base64Util.NO_WRAP));
    }

    // ---------- line wrap flags ----------

    @Test
    void noWrapProducesSingleLineForLongInput() {
        byte[] input = new byte[120];
        Arrays.fill(input, (byte) 1);
        String s = Base64Util.encodeToString(input, Base64Util.NO_WRAP);
        assertFalse(s.contains("\n"));
        assertFalse(s.contains("\r"));
    }

    @Test
    void defaultWrapsLongInputWithLineFeedAndDecodesBack() {
        byte[] input = new byte[120];
        Arrays.fill(input, (byte) 1);
        String s = Base64Util.encodeToString(input, Base64Util.DEFAULT);
        assertTrue(s.contains("\n"));
        assertFalse(s.contains("\r"));
        assertArrayEquals(input, Base64Util.decode(s, Base64Util.DEFAULT));
    }

    @Test
    void crlfWrapsLongInputWithCarriageReturnAndDecodesBack() {
        byte[] input = new byte[120];
        Arrays.fill(input, (byte) 2);
        String s = Base64Util.encodeToString(input, Base64Util.CRLF);
        assertTrue(s.contains("\r\n"));
        assertArrayEquals(input, Base64Util.decode(s, Base64Util.CRLF));
    }

    @Test
    void crlfHasNoEffectWhenNoWrapSet() {
        byte[] input = new byte[120];
        Arrays.fill(input, (byte) 3);
        String s = Base64Util.encodeToString(input, Base64Util.CRLF | Base64Util.NO_WRAP);
        assertFalse(s.contains("\r"));
        assertFalse(s.contains("\n"));
    }

    @Test
    void noCloseFlagDoesNotAffectEncodingOutput() {
        byte[] input = {10, 20, 30};
        String withNoClose = Base64Util.encodeToString(input, Base64Util.NO_WRAP | Base64Util.NO_CLOSE);
        String without = Base64Util.encodeToString(input, Base64Util.NO_WRAP);
        assertEquals(without, withNoClose);
    }

    // ---------- URL-safe alphabet ----------

    @Test
    void urlSafeUsesUnderscoreForSlashValue() {
        byte[] allFF = {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF};
        String standard = Base64Util.encodeToString(allFF, Base64Util.NO_WRAP);
        String urlSafe = Base64Util.encodeToString(allFF, Base64Util.NO_WRAP | Base64Util.URL_SAFE);
        assertEquals("////", standard);
        assertEquals("____", urlSafe);
        assertArrayEquals(allFF, Base64Util.decode(urlSafe, Base64Util.URL_SAFE));
    }

    @Test
    void urlSafeUsesDashForPlusValue() {
        byte[] input = {(byte) 0xF8, 0x00, 0x00};
        String standard = Base64Util.encodeToString(input, Base64Util.NO_WRAP);
        String urlSafe = Base64Util.encodeToString(input, Base64Util.NO_WRAP | Base64Util.URL_SAFE);
        assertEquals("+AAA", standard);
        assertEquals("-AAA", urlSafe);
        assertArrayEquals(input, Base64Util.decode(urlSafe, Base64Util.URL_SAFE));
    }

    // ---------- decode error paths (structural, not "invalid characters") ----------
    // Note: every byte outside the base64 alphabet maps to SKIP in the decode lookup
    // tables (there is no distinct "invalid character" marker besides '=' == EQUALS),
    // so stray punctuation/whitespace is always tolerated like RFC 2045 whitespace.
    // Real decode failures only come from a misplaced '=' or a truncated final group.

    @Test
    void decodeThrowsWhenEqualsAppearsBeforeAnyData() {
        assertThrows(IllegalArgumentException.class, () -> Base64Util.decode("=A", Base64Util.DEFAULT));
    }

    @Test
    void decodeThrowsForSingleDanglingCharacter() {
        assertThrows(IllegalArgumentException.class, () -> Base64Util.decode("A", Base64Util.DEFAULT));
    }

    @Test
    void decodeAllowsTwoCharactersWithoutPadding() {
        byte[] decoded = Base64Util.decode("AA", Base64Util.DEFAULT);
        assertEquals(1, decoded.length);
    }

    @Test
    void decodeAllowsThreeCharactersWithoutPadding() {
        byte[] decoded = Base64Util.decode("AAA", Base64Util.DEFAULT);
        assertEquals(2, decoded.length);
    }

    @Test
    void decodeThrowsWhenOnlyOnePaddingCharWhereTwoExpected() {
        assertThrows(IllegalArgumentException.class, () -> Base64Util.decode("AA=", Base64Util.DEFAULT));
    }

    @Test
    void decodeAllowsTwoPaddingCharsWhereTwoExpected() {
        byte[] decoded = Base64Util.decode("AA==", Base64Util.DEFAULT);
        assertEquals(1, decoded.length);
    }

    @Test
    void decodeThrowsForDataAfterCompletePadding() {
        assertThrows(IllegalArgumentException.class, () -> Base64Util.decode("AA==A", Base64Util.DEFAULT));
    }

    @Test
    void decodeSkipsEmbeddedWhitespaceAndStrayPunctuation() {
        byte[] input = {1, 2, 3, 4, 5, 6};
        String encoded = Base64Util.encodeToString(input, Base64Util.NO_WRAP);
        String withNoise = encoded.substring(0, 4) + "\n \t!#" + encoded.substring(4);
        assertArrayEquals(input, Base64Util.decode(withNoise, Base64Util.DEFAULT));
    }

    @Test
    void decodeStringOverloadDelegatesToByteArrayDecode() {
        byte[] input = {9, 8, 7};
        String encoded = Base64Util.encodeToString(input, Base64Util.NO_WRAP);
        assertArrayEquals(input, Base64Util.decode(encoded, Base64Util.NO_WRAP));
    }

    // ---------- offset/length overloads ----------

    @Test
    void encodeToStringWithOffsetAndLengthEncodesSubrange() {
        byte[] input = {0, 1, 2, 3, 4, 5, 6, 7, 8};
        String actual = Base64Util.encodeToString(input, 3, 3, Base64Util.NO_WRAP);
        String expected = Base64Util.encodeToString(new byte[]{3, 4, 5}, Base64Util.NO_WRAP);
        assertEquals(expected, actual);
    }

    @Test
    void encodeWithOffsetAndLengthProducesExpectedByteArray() {
        byte[] input = {0, 1, 2, 3, 4, 5, 6, 7, 8};
        byte[] actual = Base64Util.encode(input, 3, 3, Base64Util.NO_WRAP);
        byte[] expected = Base64Util.encode(new byte[]{3, 4, 5}, Base64Util.NO_WRAP);
        assertArrayEquals(expected, actual);
    }

    // ---------- direct Decoder/Encoder coverage (package-private classes) ----------

    @Test
    void decoderMaxOutputSizeComputesOverestimate() {
        Base64Util.Decoder decoder = new Base64Util.Decoder(Base64Util.DEFAULT, new byte[10]);
        assertEquals(10 * 3 / 4 + 10, decoder.maxOutputSize(10));
    }

    @Test
    void encoderMaxOutputSizeComputesOverestimate() {
        Base64Util.Encoder encoder = new Base64Util.Encoder(Base64Util.DEFAULT, new byte[10]);
        assertEquals(10 * 8 / 5 + 10, encoder.maxOutputSize(10));
    }

    @Test
    void decoderProcessCanContinueAcrossMultipleChunks() {
        byte[] chunk1 = "AA".getBytes(StandardCharsets.US_ASCII);
        byte[] chunk2 = "AA".getBytes(StandardCharsets.US_ASCII);
        Base64Util.Decoder decoder = new Base64Util.Decoder(Base64Util.DEFAULT, new byte[10]);
        assertTrue(decoder.process(chunk1, 0, chunk1.length, false));
        assertTrue(decoder.process(chunk2, 0, chunk2.length, true));
        assertEquals(3, decoder.op);
    }

    @Test
    void encoderProcessCarriesOneByteTailBetweenCalls() {
        byte[] output = new byte[20];
        Base64Util.Encoder encoder = new Base64Util.Encoder(Base64Util.NO_WRAP, output);
        byte[] firstChunk = {1};
        byte[] secondChunk = {2, 3};
        assertTrue(encoder.process(firstChunk, 0, firstChunk.length, false));
        assertEquals(1, encoder.tailLen);
        assertTrue(encoder.process(secondChunk, 0, secondChunk.length, true));
        byte[] actual = Arrays.copyOf(output, encoder.op);
        String expected = Base64Util.encodeToString(new byte[]{1, 2, 3}, Base64Util.NO_WRAP);
        assertEquals(expected, new String(actual, StandardCharsets.US_ASCII));
    }

    @Test
    void encoderProcessSavesSingleByteTailWhenNotFinished() {
        Base64Util.Encoder encoder = new Base64Util.Encoder(Base64Util.NO_WRAP, new byte[10]);
        byte[] input = {42};
        assertTrue(encoder.process(input, 0, input.length, false));
        assertEquals(1, encoder.tailLen);
    }

    @Test
    void encoderProcessSavesTwoByteTailWhenNotFinished() {
        Base64Util.Encoder encoder = new Base64Util.Encoder(Base64Util.NO_WRAP, new byte[10]);
        byte[] input = {42, 43};
        assertTrue(encoder.process(input, 0, input.length, false));
        assertEquals(2, encoder.tailLen);
    }

    @Test
    void encoderProcessTwoByteTailCombinesWithOneMoreByteOnFinish() {
        byte[] output = new byte[20];
        Base64Util.Encoder encoder = new Base64Util.Encoder(Base64Util.NO_WRAP, output);
        byte[] firstChunk = {5, 6};
        byte[] secondChunk = {7};
        assertTrue(encoder.process(firstChunk, 0, firstChunk.length, false));
        assertEquals(2, encoder.tailLen);
        assertTrue(encoder.process(secondChunk, 0, secondChunk.length, true));
        byte[] actual = Arrays.copyOf(output, encoder.op);
        String expected = Base64Util.encodeToString(new byte[]{5, 6, 7}, Base64Util.NO_WRAP);
        assertEquals(expected, new String(actual, StandardCharsets.US_ASCII));
    }

    // ---------- additional branch coverage ----------

    @Test
    void encodeWithNoPaddingAndExactMultipleOfThreeLengthOmitsPaddingBytes() {
        byte[] input = {1, 2, 3};
        byte[] encoded = Base64Util.encode(input, Base64Util.NO_PADDING | Base64Util.NO_WRAP);
        assertEquals(4, encoded.length);
        byte[] decoded = Base64Util.decode(encoded, Base64Util.NO_PADDING | Base64Util.NO_WRAP);
        assertArrayEquals(input, decoded);
    }

    @Test
    void decodeThrowsWhenEqualsAppearsAfterOnlyOneDataChar() {
        assertThrows(IllegalArgumentException.class, () -> Base64Util.decode("A=", Base64Util.DEFAULT));
    }

    @Test
    void decodeThrowsWhenDataFollowsSinglePaddingChar() {
        assertThrows(IllegalArgumentException.class, () -> Base64Util.decode("AB=C", Base64Util.DEFAULT));
    }

    @Test
    void encoderProcessInsertsNewlineExactlyWhenTailCombineCompletesLineGroup() {
        // Drive the encoder's internal line counter (LINE_GROUPS = 19) down to 1 via a
        // first call producing exactly 18 full tuples (54 bytes) plus a 1-byte tail,
        // then complete that tail in a second call so the newline is emitted from
        // *within* the tail-combine branch rather than the main loop.
        byte[] output = new byte[300];
        Base64Util.Encoder encoder = new Base64Util.Encoder(Base64Util.DEFAULT, output);
        byte[] firstChunk = new byte[55];
        for (int i = 0; i < firstChunk.length; i++) {
            firstChunk[i] = (byte) i;
        }
        assertTrue(encoder.process(firstChunk, 0, firstChunk.length, false));
        assertEquals(1, encoder.tailLen);

        byte[] secondChunk = {100, 101};
        assertTrue(encoder.process(secondChunk, 0, secondChunk.length, true));

        byte[] actual = Arrays.copyOf(output, encoder.op);
        String resultStr = new String(actual, StandardCharsets.US_ASCII);
        assertTrue(resultStr.contains("\n"));
    }
}
