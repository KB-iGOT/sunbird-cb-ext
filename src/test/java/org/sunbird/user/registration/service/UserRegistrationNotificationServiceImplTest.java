package org.sunbird.user.registration.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.NotificationUtil;
import org.sunbird.user.registration.model.UserRegistration;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserRegistrationNotificationServiceImplTest {

    @Mock
    private CbExtServerProperties serverProperties;
    @Mock
    private NotificationUtil notificationUtil;

    private UserRegistrationNotificationServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new UserRegistrationNotificationServiceImpl();
        setField("serverProperties", serverProperties);
        setField("notificationUtil", notificationUtil);

        when(serverProperties.getUserRegistrationSubject()).thenReturn("Registration Update");
        when(serverProperties.getUserRegistrationStatus()).thenReturn("Status: {status}");
        when(serverProperties.getUserRegistrationTitle()).thenReturn("Title: {status}");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = UserRegistrationNotificationServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    @SuppressWarnings("unchecked")
    @Test
    void sendNotification_deniedStatus_buildsConfigAndSendsNotification() {
        UserRegistration userRegistration = new UserRegistration();
        userRegistration.setEmail("user@example.com");
        userRegistration.setStatus("WF_DENIED");
        userRegistration.setRegistrationCode("REG-1");

        service.sendNotification(userRegistration);

        verify(notificationUtil).sendNotification(anyList());
    }

    @Test
    void sendNotification_unknownStatus_skipsSendingNotification() {
        UserRegistration userRegistration = new UserRegistration();
        userRegistration.setEmail("user@example.com");
        userRegistration.setStatus("UNKNOWN_STATUS");
        userRegistration.setRegistrationCode("REG-2");

        service.sendNotification(userRegistration);

        verify(notificationUtil, never()).sendNotification(anyList());
    }
}
