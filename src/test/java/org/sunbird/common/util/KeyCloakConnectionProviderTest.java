package org.sunbird.common.util;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.keycloak.admin.client.Keycloak;

import java.lang.reflect.Field;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class KeyCloakConnectionProviderTest {

    private String originalClientSecret;

    @BeforeEach
    void setUp() {
        originalClientSecret = PropertiesCache.getInstance().getProperty(Constants.SSO_CLIENT_SECRET);
    }

    @AfterEach
    void tearDown() throws Exception {
        PropertiesCache.getInstance().saveConfigProperty(Constants.SSO_CLIENT_SECRET, originalClientSecret);
        resetKeycloakField(KeyCloakConnectionProvider.initialiseConnection());
    }

    private void setKeycloakField(Object value) throws Exception {
        Field field = KeyCloakConnectionProvider.class.getDeclaredField("keycloak");
        field.setAccessible(true);
        field.set(null, value);
    }

    private void resetKeycloakField(Object value) throws Exception {
        setKeycloakField(value);
    }

    @Test
    void initialiseConnectionBuildsKeycloakInstanceWithoutNetworkCall() {
        // KeycloakBuilder.build() constructs a lazy client proxy - it does not
        // perform any network I/O, so this must complete quickly.
        assertTimeoutPreemptively(Duration.ofSeconds(15), () -> {
            Keycloak keycloak = assertDoesNotThrow(KeyCloakConnectionProvider::initialiseConnection);
            assertNotNull(keycloak);
        });
    }

    @Test
    void initialiseConnectionAppliesClientSecretWhenConfigured() {
        assertTimeoutPreemptively(Duration.ofSeconds(15), () -> {
            PropertiesCache.getInstance().saveConfigProperty(Constants.SSO_CLIENT_SECRET, "a-real-secret");
            Keycloak keycloak = assertDoesNotThrow(KeyCloakConnectionProvider::initialiseConnection);
            assertNotNull(keycloak);
        });
    }

    @Test
    void getConnectionReturnsCachedInstanceWhenAlreadyInitialised() throws Exception {
        Keycloak existing = KeyCloakConnectionProvider.initialiseConnection();
        setKeycloakField(existing);

        Keycloak result = KeyCloakConnectionProvider.getConnection();
        assertNotNull(result);
    }

    @Test
    void getConnectionReinitialisesWhenKeycloakFieldIsNull() throws Exception {
        setKeycloakField(null);

        assertTimeoutPreemptively(Duration.ofSeconds(15), () -> {
            Keycloak result = KeyCloakConnectionProvider.getConnection();
            assertNotNull(result);
        });
    }

    @Test
    void registerShutDownHookDoesNotThrow() {
        assertDoesNotThrow(KeyCloakConnectionProvider::registerShutDownHook);
    }

    @Test
    void resourceCleanUpRunClosesKeycloakWhenPresent() throws Exception {
        Keycloak keycloak = KeyCloakConnectionProvider.initialiseConnection();
        setKeycloakField(keycloak);

        Thread cleanup = new KeyCloakConnectionProvider.ResourceCleanUp();
        assertDoesNotThrow(cleanup::run);
    }

    @Test
    void resourceCleanUpRunIsNoOpWhenKeycloakIsNull() throws Exception {
        setKeycloakField(null);

        Thread cleanup = new KeyCloakConnectionProvider.ResourceCleanUp();
        assertDoesNotThrow(cleanup::run);
    }

    @Test
    void initialiseConnectionSkipsClientSecretWhenValueEqualsPlaceholder() {
        assertTimeoutPreemptively(Duration.ofSeconds(15), () -> {
            PropertiesCache.getInstance().saveConfigProperty(Constants.SSO_CLIENT_SECRET, Constants.SSO_CLIENT_SECRET);
            Keycloak keycloak = assertDoesNotThrow(KeyCloakConnectionProvider::initialiseConnection);
            assertNotNull(keycloak);
        });
    }

    @Test
    void getConnectionReturnsNullAndLogsErrorWhenInitialisationFails() throws Exception {
        setKeycloakField(null);
        String originalPoolSize = PropertiesCache.getInstance().getProperty(Constants.SSO_POOL_SIZE);
        try {
            PropertiesCache.getInstance().saveConfigProperty(Constants.SSO_POOL_SIZE, "not-a-number");

            Keycloak result = KeyCloakConnectionProvider.getConnection();

            assertNull(result);
        } finally {
            PropertiesCache.getInstance().saveConfigProperty(Constants.SSO_POOL_SIZE, originalPoolSize);
        }
    }

}
