package org.sunbird.ratings.responsecode;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ResponseCodeTest {

    @Test
    void getErrorCodeAndMessage_returnConfiguredValues() {
        assertEquals(ResponseMessage.Key.INVALID_RATING, ResponseCode.INVALID_RATING.getErrorCode());
        assertEquals(ResponseMessage.Message.INVALID_RATING, ResponseCode.INVALID_RATING.getErrorMessage());
    }

    @Test
    void setErrorCodeAndMessage_updatesValues() {
        ResponseCode code = ResponseCode.INVALID_REVIEW;
        String originalCode = code.getErrorCode();
        String originalMessage = code.getErrorMessage();
        try {
            code.setErrorCode("NEW_CODE");
            code.setErrorMessage("NEW_MESSAGE");
            assertEquals("NEW_CODE", code.getErrorCode());
            assertEquals("NEW_MESSAGE", code.getErrorMessage());
        } finally {
            code.setErrorCode(originalCode);
            code.setErrorMessage(originalMessage);
        }
    }

    @Test
    void getResponseCodeAndSetResponseCode_updatesValue() {
        ResponseCode code = ResponseCode.OK;
        int original = code.getResponseCode();
        try {
            assertEquals(200, original);
            code.setResponseCode(201);
            assertEquals(201, code.getResponseCode());
        } finally {
            code.setResponseCode(original);
        }
    }

    @Test
    void getMessage_alwaysReturnsEmptyString() {
        assertEquals("", ResponseCode.SUCCESS.getMessage(1));
    }

    @Test
    void getResponseMessage_blankCode_returnsEmptyString() {
        assertEquals("", ResponseCode.getResponseMessage(""));
        assertEquals("", ResponseCode.getResponseMessage(null));
    }

    @Test
    void getResponseMessage_matchingCode_returnsMessage() {
        assertEquals(ResponseMessage.Message.INVALID_RATING,
                ResponseCode.getResponseMessage(ResponseMessage.Key.INVALID_RATING));
    }

    @Test
    void getResponse_blankCode_returnsNull() {
        assertNull(ResponseCode.getResponse(""));
        assertNull(ResponseCode.getResponse(null));
    }

    @Test
    void getResponse_matchingCode_returnsEnumConstant() {
        ResponseCode result = ResponseCode.getResponse(ResponseMessage.Key.INVALID_RATING);
        assertEquals(ResponseCode.INVALID_RATING, result);
    }

    @Test
    void getResponse_unmatchedCode_throwsNpeOnHttpStatusConstants() {
        // Constants built from the int constructor (OK, BAD_REQUEST, ...) never set errorCode,
        // so once the search reaches them a NullPointerException is raised instead of a clean "not found".
        assertThrows(NullPointerException.class, () -> ResponseCode.getResponse("NO_SUCH_CODE"));
    }
}
