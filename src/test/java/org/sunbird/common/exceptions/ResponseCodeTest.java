package org.sunbird.common.exceptions;

import org.junit.jupiter.api.Test;
import org.sunbird.common.util.Constants;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ResponseCodeTest {

    @Test
    void getResponseReturnsNullForBlankErrorCode() {
        assertNull(ResponseCode.getResponse(""));
        assertNull(ResponseCode.getResponse(null));
        assertNull(ResponseCode.getResponse("   "));
    }

    @Test
    void getResponseReturnsUnauthorizedForConstantsUnauthorizedCode() {
        assertEquals(ResponseCode.UN_AUTHORIZED, ResponseCode.getResponse(Constants.UNAUTHORIZED));
    }

    @Test
    void getResponseFindsMatchingEnumByErrorCode() {
        assertEquals(ResponseCode.internalError, ResponseCode.getResponse(ResponseCode.internalError.getErrorCode()));
    }

    @Test
    void getResponseThrowsWhenNoMatchFoundAndEnumWithoutErrorCodeIsReached() {
        // ResponseCode.OK/CLIENT_ERROR/SERVER_ERROR are constructed without an
        // errorCode (it stays null), so the loop's response.getErrorCode().equals(errorCode)
        // call throws a NullPointerException once it reaches them without a match -
        // this documents the current production behavior for an unmatched code.
        assertThrows(NullPointerException.class, () -> ResponseCode.getResponse("no-such-error-code"));
    }

    @Test
    void getMessageAlwaysReturnsEmptyString() {
        assertEquals("", ResponseCode.internalError.getMessage(404));
        assertEquals("", ResponseCode.UN_AUTHORIZED.getMessage(0));
    }

    @Test
    void errorCodeGetterAndSetterRoundTrip() {
        ResponseCode code = ResponseCode.internalError;
        String original = code.getErrorCode();
        try {
            code.setErrorCode("custom-code");
            assertEquals("custom-code", code.getErrorCode());
        } finally {
            code.setErrorCode(original);
        }
    }

    @Test
    void errorMessageGetterAndSetterRoundTrip() {
        ResponseCode code = ResponseCode.internalError;
        String original = code.getErrorMessage();
        try {
            code.setErrorMessage("custom-message");
            assertEquals("custom-message", code.getErrorMessage());
        } finally {
            code.setErrorMessage(original);
        }
    }

    @Test
    void responseCodeGetterAndSetterRoundTrip() {
        ResponseCode code = ResponseCode.OK;
        int original = code.getResponseCode();
        try {
            code.setResponseCode(999);
            assertEquals(999, code.getResponseCode());
        } finally {
            code.setResponseCode(original);
        }
    }

    @Test
    void enumValuesContainAllExpectedConstants() {
        assertEquals(5, ResponseCode.values().length);
        assertEquals(200, ResponseCode.OK.getResponseCode());
        assertEquals(400, ResponseCode.CLIENT_ERROR.getResponseCode());
        assertEquals(500, ResponseCode.SERVER_ERROR.getResponseCode());
    }
}
