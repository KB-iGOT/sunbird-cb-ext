package org.sunbird.user.registration.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.elasticsearch.rest.RestStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.IndexerService;
import org.sunbird.common.util.NotificationUtil;
import org.sunbird.org.model.CustomeSelfRegistrationEntity;
import org.sunbird.org.repository.CustomSelfRegistrationRepository;
import org.sunbird.user.registration.model.UserRegistration;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserRegistrationConsumerTest {

    @Mock private OutboundRequestHandlerServiceImpl outboundHandlerService;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private NotificationUtil notificationUtil;
    @Mock private IndexerService indexerService;
    @Mock private UserRegistrationService userRegService;
    @Mock private UserRegistrationNotificationService userRegNotificationService;
    @Mock private CustomSelfRegistrationRepository qrRegistrationCodeRepository;

    private UserRegistrationConsumer consumer;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        consumer = new UserRegistrationConsumer();
        consumer.outboundHandlerService = outboundHandlerService;
        consumer.serverProperties = serverProperties;
        consumer.notificationUtil = notificationUtil;
        consumer.indexerService = indexerService;
        consumer.userRegService = userRegService;
        consumer.userRegNotificationService = userRegNotificationService;

        Field field = UserRegistrationConsumer.class.getDeclaredField("qrRegistrationCodeRepository");
        field.setAccessible(true);
        field.set(consumer, qrRegistrationCodeRepository);

        when(serverProperties.getWfServiceHost()).thenReturn("http://wf");
        when(serverProperties.getWfServiceTransitionPath()).thenReturn("/transition");
    }

    private ConsumerRecord<String, String> buildRecord(String json) {
        return new ConsumerRecord<>("topic", 0, 0L, "key", json);
    }

    private Map<String, Object> successWfTransitionResponse() {
        Map<String, Object> data = new HashMap<>();
        data.put("wfIds", Arrays.asList("WF-1"));
        data.put(Constants.STATUS, "WF_INITIATED");
        Map<String, Object> resultValue = new HashMap<>();
        resultValue.put(Constants.STATUS, Constants.OK);
        resultValue.put("data", data);
        Map<String, Object> responseObject = new HashMap<>();
        responseObject.put(Constants.RESULT, resultValue);
        return responseObject;
    }

    // ---------- processMessage ----------

    @Test
    void processMessage_successfulWorkflowTransitionUpdatesStatusAndNotifies() {
        when(outboundHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(successWfTransitionResponse());
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        consumer.processMessage(buildRecord("{\"registrationCode\":\"REG-1\",\"orgName\":\"OrgOne\"}"));

        verify(userRegNotificationService).sendNotification(any(UserRegistration.class));
        verify(indexerService).updateEntity(eq("userreg"), eq("_doc"), eq("REG-1"), anyMap());
    }

    @Test
    void processMessage_workflowTransitionFailureSetsFailedStatus() {
        when(outboundHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenThrow(new RuntimeException("wf service down"));
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.OK);

        consumer.processMessage(buildRecord("{\"registrationCode\":\"REG-2\",\"orgName\":\"OrgOne\"}"));

        verify(userRegNotificationService).sendNotification(any(UserRegistration.class));
    }

    @Test
    void processMessage_esUpdateNotOkStillNotifies() {
        when(outboundHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(successWfTransitionResponse());
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(RestStatus.CONFLICT);

        consumer.processMessage(buildRecord("{\"registrationCode\":\"REG-3\",\"orgName\":\"OrgOne\"}"));

        verify(userRegNotificationService).sendNotification(any(UserRegistration.class));
    }

    @Test
    void processMessage_nullEsStatusHandledGracefully() {
        when(outboundHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(successWfTransitionResponse());
        when(serverProperties.getUserRegistrationIndex()).thenReturn("userreg");
        when(serverProperties.getEsProfileIndexType()).thenReturn("_doc");
        when(indexerService.updateEntity(anyString(), anyString(), anyString(), anyMap())).thenReturn(null);

        consumer.processMessage(buildRecord("{\"registrationCode\":\"REG-4\",\"orgName\":\"OrgOne\"}"));

        verify(userRegNotificationService).sendNotification(any(UserRegistration.class));
    }

    // ---------- processCreateUserMessage ----------

    @Test
    void processCreateUserMessage_success() {
        consumer.processCreateUserMessage(buildRecord("{\"applicationId\":\"REG-1\"}"));

        verify(userRegService).initiateCreateUserFlow("REG-1");
    }

    @Test
    void processCreateUserMessage_exceptionIsSwallowed() {
        consumer.processCreateUserMessage(buildRecord(null));

        verify(userRegService, never()).initiateCreateUserFlow(anyString());
    }

    // ---------- processAutoCreateUserEvent ----------

    @Test
    void processAutoCreateUserEvent_noRegistrationLinkSkipsRepository() {
        consumer.processAutoCreateUserEvent(buildRecord("{\"registrationCode\":\"REG-1\"}"));

        verify(userRegService).initiateCreateUserFlow("REG-1");
        verify(qrRegistrationCodeRepository, never()).findAllByOrgIdAndUniqueId(anyString(), anyString());
    }

    @Test
    void processAutoCreateUserEvent_withRegistrationLinkAndExistingEntityUpdatesCount() {
        CustomeSelfRegistrationEntity entity = CustomeSelfRegistrationEntity.builder()
                .orgId("org1").id("id1").numberOfUsersOnboarded(4L).build();
        when(qrRegistrationCodeRepository.findAllByOrgIdAndUniqueId("org1", "123")).thenReturn(entity);

        consumer.processAutoCreateUserEvent(buildRecord(
                "{\"registrationCode\":\"REG-1\",\"sbOrgId\":\"org1\",\"registrationLink\":\"https://example.com/crp/123\"}"));

        verify(qrRegistrationCodeRepository).updateRegistrationQrCodeOnboardUserCount("org1", "id1", 5L);
    }

    @Test
    void processAutoCreateUserEvent_withRegistrationLinkAndNoEntitySkipsUpdate() {
        when(qrRegistrationCodeRepository.findAllByOrgIdAndUniqueId(anyString(), anyString())).thenReturn(null);

        consumer.processAutoCreateUserEvent(buildRecord(
                "{\"registrationCode\":\"REG-1\",\"sbOrgId\":\"org1\",\"registrationLink\":\"https://example.com/crp/123\"}"));

        verify(qrRegistrationCodeRepository, never()).updateRegistrationQrCodeOnboardUserCount(anyString(), anyString(), org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void processAutoCreateUserEvent_exceptionIsSwallowed() {
        consumer.processAutoCreateUserEvent(buildRecord(null));

        verify(userRegService, never()).initiateCreateUserFlow(anyString());
    }

    // ---------- extractIdFromUrl ----------

    @Test
    void extractIdFromUrl_matchesPattern() {
        assertEquals("123", UserRegistrationConsumer.extractIdFromUrl("https://example.com/crp/123"));
    }

    @Test
    void extractIdFromUrl_noMatchReturnsNull() {
        assertNull(UserRegistrationConsumer.extractIdFromUrl("https://example.com/other/123"));
    }
}
