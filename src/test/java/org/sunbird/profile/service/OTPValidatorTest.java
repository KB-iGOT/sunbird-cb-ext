package org.sunbird.profile.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class OTPValidatorTest {

    @Mock
    private CbExtServerProperties serverConfig;

    @Mock
    private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;

    private OTPValidator otpValidator;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        otpValidator = new OTPValidator();
        setField("serverConfig", serverConfig);
        setField("outboundRequestHandlerService", outboundRequestHandlerService);

        when(serverConfig.getLearnerServiceHost()).thenReturn("http://learner-host");
        when(serverConfig.getLmsOTPVerifyPath()).thenReturn("/otp/verify");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = OTPValidator.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(otpValidator, value);
    }

    private Map<String, Object> personalDetailsRequest(Map<String, Object> personalDetails) {
        Map<String, Object> profileDetailsMap = new HashMap<>();
        profileDetailsMap.put(Constants.PERSONAL_DETAILS, personalDetails);
        return profileDetailsMap;
    }

    private Map<String, Object> okApiResponse() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "OK");
        return apiResponse;
    }

    private Map<String, Object> failedApiResponse() {
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        return apiResponse;
    }

    @Test
    void validateOTPForPersonalDetails_noPersonalDetailsKey_returnsTrue() {
        Map<String, Object> profileDetailsMap = new HashMap<>();
        SBApiResponse response = new SBApiResponse();

        boolean result = otpValidator.validateOTPForPersonalDetails(profileDetailsMap, new HashMap<>(), response, "token");

        assertTrue(result);
    }

    @Test
    void validateOTPForPersonalDetails_mobileChanged_missingPhoneOtp_returnsFalse() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.MOBILE, "9999999999");
        Map<String, Object> profileDetailsMap = personalDetailsRequest(personalDetails);
        SBApiResponse response = new SBApiResponse();

        boolean result = otpValidator.validateOTPForPersonalDetails(profileDetailsMap, new HashMap<>(), response, "token");

        assertFalse(result);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("Phone OTP is required for mobile number update", response.getParams().getErrmsg());
    }

    @Test
    void validateOTPForPersonalDetails_mobileChanged_blankPhoneOtp_returnsFalse() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.MOBILE, "9999999999");
        Map<String, Object> profileDetailsMap = personalDetailsRequest(personalDetails);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.PHONE_OTP, "   ");
        SBApiResponse response = new SBApiResponse();

        boolean result = otpValidator.validateOTPForPersonalDetails(profileDetailsMap, requestData, response, "token");

        assertFalse(result);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Phone OTP is required for mobile number update", response.getParams().getErrmsg());
    }

    @Test
    void validateOTPForPersonalDetails_mobileChanged_invalidOtp_returnsFalse() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.MOBILE, "9999999999");
        Map<String, Object> profileDetailsMap = personalDetailsRequest(personalDetails);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.PHONE_OTP, "1234");
        SBApiResponse response = new SBApiResponse();

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(failedApiResponse());

        boolean result = otpValidator.validateOTPForPersonalDetails(profileDetailsMap, requestData, response, "token");

        assertFalse(result);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals("Invalid phone OTP", response.getParams().getErrmsg());
    }

    @Test
    void validateOTPForPersonalDetails_mobileChanged_validOtp_removesPhoneOtpAndContinues() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.MOBILE, "9999999999");
        Map<String, Object> profileDetailsMap = personalDetailsRequest(personalDetails);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.PHONE_OTP, "1234");
        SBApiResponse response = new SBApiResponse();

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(okApiResponse());

        boolean result = otpValidator.validateOTPForPersonalDetails(profileDetailsMap, requestData, response, "token");

        assertTrue(result);
        assertFalse(requestData.containsKey(Constants.PHONE_OTP));
    }

    @Test
    void validateOTPForPersonalDetails_emailChanged_missingEmailOtp_returnsFalse() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, "user@example.com");
        Map<String, Object> profileDetailsMap = personalDetailsRequest(personalDetails);
        SBApiResponse response = new SBApiResponse();

        boolean result = otpValidator.validateOTPForPersonalDetails(profileDetailsMap, new HashMap<>(), response, "token");

        assertFalse(result);
        assertEquals("Email OTP is required for email update", response.getParams().getErrmsg());
    }

    @Test
    void validateOTPForPersonalDetails_emailChanged_blankEmailOtp_returnsFalse() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, "user@example.com");
        Map<String, Object> profileDetailsMap = personalDetailsRequest(personalDetails);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.EMAIL_OTP, "");
        SBApiResponse response = new SBApiResponse();

        boolean result = otpValidator.validateOTPForPersonalDetails(profileDetailsMap, requestData, response, "token");

        assertFalse(result);
        assertEquals("Email OTP is required for email update", response.getParams().getErrmsg());
    }

    @Test
    void validateOTPForPersonalDetails_emailChanged_invalidOtp_returnsFalse() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, "user@example.com");
        Map<String, Object> profileDetailsMap = personalDetailsRequest(personalDetails);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.EMAIL_OTP, "4321");
        SBApiResponse response = new SBApiResponse();

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(failedApiResponse());

        boolean result = otpValidator.validateOTPForPersonalDetails(profileDetailsMap, requestData, response, "token");

        assertFalse(result);
        assertEquals("Invalid email OTP", response.getParams().getErrmsg());
    }

    @Test
    void validateOTPForPersonalDetails_emailChanged_validOtp_removesEmailOtpAndReturnsTrue() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, "user@example.com");
        Map<String, Object> profileDetailsMap = personalDetailsRequest(personalDetails);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.EMAIL_OTP, "4321");
        SBApiResponse response = new SBApiResponse();

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(okApiResponse());

        boolean result = otpValidator.validateOTPForPersonalDetails(profileDetailsMap, requestData, response, "token");

        assertTrue(result);
        assertFalse(requestData.containsKey(Constants.EMAIL_OTP));
    }

    @Test
    void validateOTPForPersonalDetails_mobileAndEmailBothChanged_bothValid_returnsTrue() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.MOBILE, "9999999999");
        personalDetails.put(Constants.PRIMARY_EMAIL, "user@example.com");
        Map<String, Object> profileDetailsMap = personalDetailsRequest(personalDetails);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.PHONE_OTP, "1234");
        requestData.put(Constants.EMAIL_OTP, "4321");
        SBApiResponse response = new SBApiResponse();

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(okApiResponse());

        boolean result = otpValidator.validateOTPForPersonalDetails(profileDetailsMap, requestData, response, "token");

        assertTrue(result);
    }

    @Test
    void validateOTPForPersonalDetails_outboundThrowsException_treatsAsInvalidOtp() {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.MOBILE, "9999999999");
        Map<String, Object> profileDetailsMap = personalDetailsRequest(personalDetails);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.PHONE_OTP, "1234");
        SBApiResponse response = new SBApiResponse();

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("network error"));

        boolean result = otpValidator.validateOTPForPersonalDetails(profileDetailsMap, requestData, response, "token");

        assertFalse(result);
        assertEquals("Invalid phone OTP", response.getParams().getErrmsg());
    }
}
