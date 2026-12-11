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
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new UserRegistrationNotificationServiceImpl(serverProperties, notificationUtil);

        when(serverProperties.getUserRegistrationSubject()).thenReturn("Registration Update");
        when(serverProperties.getUserRegistrationStatus()).thenReturn("Status: {status}");
        when(serverProperties.getUserRegistrationTitle()).thenReturn("Title: {status}");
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

    @Test
    void sendNotification_initiatedStatus_buildsConfigAndSendsNotification() {
        when(serverProperties.getUserRegistrationThankyouMessage()).thenReturn("Thank you");
        when(serverProperties.getUserRegistrationInitiatedMessage()).thenReturn("Your code is {regCode}");

        UserRegistration userRegistration = new UserRegistration();
        userRegistration.setEmail("user@example.com");
        userRegistration.setStatus("WF_INITIATED");
        userRegistration.setRegistrationCode("REG-3");

        service.sendNotification(userRegistration);

        verify(notificationUtil).sendNotification(anyList());
    }

    @Test
    void sendNotification_approvedStatus_buildsConfigAndSendsNotification() {
        when(serverProperties.getUserRegistrationApprovedMessage()).thenReturn("Approved message");
        when(serverProperties.getUserRegistrationDomainName()).thenReturn("https://example.com");
        when(serverProperties.getUserRegisterationButtonName()).thenReturn("Go");

        UserRegistration userRegistration = new UserRegistration();
        userRegistration.setEmail("user@example.com");
        userRegistration.setStatus("WF_APPROVED");
        userRegistration.setRegistrationCode("REG-4");

        service.sendNotification(userRegistration);

        verify(notificationUtil).sendNotification(anyList());
    }

    @Test
    void sendNotification_failedStatus_buildsConfigAndSendsNotification() {
        when(serverProperties.getUserRegistrationFailedMessage()).thenReturn("Failed message");

        UserRegistration userRegistration = new UserRegistration();
        userRegistration.setEmail("user@example.com");
        userRegistration.setStatus("FAILED");
        userRegistration.setRegistrationCode("REG-5");

        service.sendNotification(userRegistration);

        verify(notificationUtil).sendNotification(anyList());
    }
}
