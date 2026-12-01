package org.sunbird.common.util;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.keycloak.common.util.Time;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.sunbird.common.model.KeyData;
import org.sunbird.common.model.SBApiResponse;

import java.nio.charset.StandardCharsets;
import java.security.PublicKey;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AccessTokenValidatorTest {

    private static final String KEY_ID = "key1";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private AccessTokenValidator validator;
    private KeyManager keyManager;
    private String realmUrl;

    @BeforeEach
    void setUp() {
        validator = new AccessTokenValidator();
        keyManager = mock(KeyManager.class);
        validator.keyManager = keyManager;

        PropertiesCache cache = PropertiesCache.getInstance();
        realmUrl = cache.getProperty(Constants.SSO_URL) + "realms/" + cache.getProperty(Constants.SSO_REALM);

        KeyData keyData = new KeyData(KEY_ID, mock(PublicKey.class));
        when(keyManager.getPublicKey(KEY_ID)).thenReturn(keyData);
    }

    @AfterEach
    void tearDown() {
        // nothing to clean up: MockedStatic instances are opened/closed per-test in try-with-resources.
    }

    private String b64(String json) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(json.getBytes(StandardCharsets.UTF_8));
    }

    private String buildToken(Map<String, Object> bodyClaims) throws Exception {
        Map<String, Object> header = new HashMap<>();
        header.put("kid", KEY_ID);
        String headerPart = b64(MAPPER.writeValueAsString(header));
        String bodyPart = b64(MAPPER.writeValueAsString(bodyClaims));
        String sigPart = b64("fake-signature");
        return headerPart + "." + bodyPart + "." + sigPart;
    }

    private Map<String, Object> validBodyClaims(String sub) {
        Map<String, Object> body = new HashMap<>();
        body.put("exp", Time.currentTime() + 100000);
        body.put("iss", realmUrl);
        body.put("sub", sub);
        return body;
    }

    // ---------- verifyUserToken ----------

    @Test
    void verifyUserTokenReturnsUserIdWhenTokenValid() throws Exception {
        String token = buildToken(validBodyClaims("f:realm:actual-user-id"));
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            assertEquals("actual-user-id", validator.verifyUserToken(token));
        }
    }

    @Test
    void verifyUserTokenReturnsSubAsIsWhenNoColonPresent() throws Exception {
        String token = buildToken(validBodyClaims("plainUserId"));
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            assertEquals("plainUserId", validator.verifyUserToken(token));
        }
    }

    @Test
    void verifyUserTokenReturnsUnauthorizedWhenIssuerDoesNotMatch() throws Exception {
        Map<String, Object> claims = validBodyClaims("u:1");
        claims.put("iss", "https://not-the-expected-issuer/");
        String token = buildToken(claims);
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            assertEquals(Constants._UNAUTHORIZED, validator.verifyUserToken(token));
        }
    }

    @Test
    void verifyUserTokenReturnsUnauthorizedWhenSignatureInvalid() throws Exception {
        String token = buildToken(validBodyClaims("u:1"));
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(false);
            assertEquals(Constants._UNAUTHORIZED, validator.verifyUserToken(token));
        }
    }

    @Test
    void verifyUserTokenReturnsUnauthorizedWhenTokenExpired() throws Exception {
        Map<String, Object> claims = validBodyClaims("u:1");
        claims.put("exp", Time.currentTime() - 100000);
        String token = buildToken(claims);
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            assertEquals(Constants._UNAUTHORIZED, validator.verifyUserToken(token));
        }
    }

    @Test
    void verifyUserTokenReturnsUnauthorizedForMalformedToken() {
        assertEquals(Constants._UNAUTHORIZED, validator.verifyUserToken("not-a-valid-jwt"));
    }

    @Test
    void verifyUserTokenReturnsUnauthorizedWhenIssClaimIsNotAString() throws Exception {
        Map<String, Object> claims = validBodyClaims("u:1");
        claims.put("iss", 12345);
        String token = buildToken(claims);
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            assertEquals(Constants._UNAUTHORIZED, validator.verifyUserToken(token));
        }
    }

    // ---------- fetchUserIdFromAccessToken(token) ----------

    @Test
    void fetchUserIdFromAccessTokenReturnsNullForNullInput() {
        assertNull(validator.fetchUserIdFromAccessToken(null));
    }

    @Test
    void fetchUserIdFromAccessTokenReturnsUserIdForValidToken() throws Exception {
        String token = buildToken(validBodyClaims("r:user-42"));
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            assertEquals("user-42", validator.fetchUserIdFromAccessToken(token));
        }
    }

    @Test
    void fetchUserIdFromAccessTokenReturnsNullWhenUnauthorized() {
        assertNull(validator.fetchUserIdFromAccessToken("not-a-valid-jwt"));
    }

    @Test
    void fetchUserIdFromAccessTokenCatchesExceptionFromVerifyUserToken() {
        AccessTokenValidator spyValidator = Mockito.spy(validator);
        doThrow(new RuntimeException("boom")).when(spyValidator).verifyUserToken(anyString());
        assertNull(spyValidator.fetchUserIdFromAccessToken("some-token"));
    }

    // ---------- fetchUserIdFromAccessToken(token, response) ----------

    @Test
    void fetchUserIdFromAccessTokenWithResponseReturnsUserIdForValidToken() throws Exception {
        String token = buildToken(validBodyClaims("r:user-99"));
        SBApiResponse response = new SBApiResponse();
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            assertEquals("user-99", validator.fetchUserIdFromAccessToken(token, response));
        }
    }

    @Test
    void fetchUserIdFromAccessTokenWithResponseSetsFailureDetailsWhenUnauthorized() {
        SBApiResponse response = new SBApiResponse();
        assertNull(validator.fetchUserIdFromAccessToken("not-a-valid-jwt", response));
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.ACCESS_TOKEN_IS_EXPIRED, response.getParams().getErrmsg());
    }

    @Test
    void fetchUserIdFromAccessTokenWithResponseCatchesExceptionFromVerifyUserToken() {
        AccessTokenValidator spyValidator = Mockito.spy(validator);
        doThrow(new RuntimeException("boom")).when(spyValidator).verifyUserToken(anyString());
        SBApiResponse response = new SBApiResponse();
        assertNull(spyValidator.fetchUserIdFromAccessToken("some-token", response));
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.ACCESS_TOKEN_VALIDATION_FAILED, response.getParams().getErrmsg());
    }

    // ---------- extractTokenPayload ----------

    @Test
    void extractTokenPayloadReturnsClaimsWhenValid() throws Exception {
        String token = buildToken(validBodyClaims("u:1"));
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            Map<String, Object> payload = validator.extractTokenPayload(token);
            assertEquals(realmUrl, payload.get("iss"));
        }
    }

    @Test
    void extractTokenPayloadReturnsEmptyMapWhenInvalid() {
        assertTrue(validator.extractTokenPayload("not-a-valid-jwt").isEmpty());
    }

    @Test
    void extractTokenPayloadReturnsEmptyMapWhenIssNotAString() throws Exception {
        Map<String, Object> claims = validBodyClaims("u:1");
        claims.put("iss", 999);
        String token = buildToken(claims);
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            assertTrue(validator.extractTokenPayload(token).isEmpty());
        }
    }

    // ---------- fetchUserRolesFromToken ----------

    @Test
    void fetchUserRolesFromTokenReturnsRolesWhenPresent() throws Exception {
        Map<String, Object> claims = validBodyClaims("u:1");
        claims.put("user_roles", java.util.Arrays.asList("ADMIN", "USER"));
        String token = buildToken(claims);
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            List<String> roles = validator.fetchUserRolesFromToken(token);
            assertEquals(java.util.Arrays.asList("ADMIN", "USER"), roles);
        }
    }

    @Test
    void fetchUserRolesFromTokenReturnsEmptyListWhenRolesAbsent() throws Exception {
        String token = buildToken(validBodyClaims("u:1"));
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            assertEquals(Collections.emptyList(), validator.fetchUserRolesFromToken(token));
        }
    }

    @Test
    void fetchUserRolesFromTokenReturnsEmptyListWhenTokenBodyEmpty() {
        assertEquals(Collections.emptyList(), validator.fetchUserRolesFromToken("not-a-valid-jwt"));
    }

    @Test
    void fetchUserRolesFromTokenReturnsEmptyListWhenRolesNotAList() throws Exception {
        Map<String, Object> claims = validBodyClaims("u:1");
        claims.put("user_roles", "not-a-list");
        String token = buildToken(claims);
        try (MockedStatic<CryptoUtil> crypto = Mockito.mockStatic(CryptoUtil.class)) {
            crypto.when(() -> CryptoUtil.verifyRSASign(anyString(), any(), any(), anyString())).thenReturn(true);
            assertEquals(Collections.emptyList(), validator.fetchUserRolesFromToken(token));
        }
    }
}
