package org.sunbird.user.util;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.core.producer.Producer;
import org.sunbird.telemetry.model.AuditEvents;
import org.sunbird.telemetry.model.LastLoginInfo;
import org.sunbird.telemetry.model.ObjectData;

import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TelemetryUtilsTest {

    @Mock private CbExtServerProperties cbExtServerProperties;
    @Mock private Producer producer;

    private TelemetryUtils telemetryUtils;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        telemetryUtils = new TelemetryUtils(cbExtServerProperties, producer);
        when(cbExtServerProperties.getVersion()).thenReturn("3.0");
        when(cbExtServerProperties.getFirstLoginId()).thenReturn("first.login.pdata.id");
        when(cbExtServerProperties.getFirstLoginPid()).thenReturn("first.login.pdata.pid");
    }

    @Test
    void getUserslastLoginTelemetryEventDataBuildsEventFromLoginInfo() {
        LastLoginInfo loginInfo = new LastLoginInfo("user1", 100L, new Date(), "org1");

        AuditEvents event = telemetryUtils.getUserslastLoginTelemetryEventData(loginInfo);

        assertNotNull(event);
        assertNotNull(event.getMid());
        assertEquals("3.0", event.getVer());
        assertNotNull(event.getActor());
        assertEquals("user1", event.getActor().getId());
        assertNotNull(event.getContext());
        assertNotNull(event.getObject());
        assertEquals("user1", ((ObjectData) event.getObject()).getId());
        assertNotNull(event.getEdata());
    }

    @Test
    void pushDataToKafkaPushesSerializedEventToProducer() {
        LastLoginInfo loginInfo = new LastLoginInfo("user2", 200L, new Date(), "org2");
        AuditEvents event = telemetryUtils.getUserslastLoginTelemetryEventData(loginInfo);

        telemetryUtils.pushDataToKafka(event, "telemetry-topic");

        verify(producer).push(anyString(), any(AuditEvents.class));
    }

    @Test
    void pushDataToKafkaPropagatesProducerRuntimeFailure() {
        LastLoginInfo loginInfo = new LastLoginInfo("user3", 300L, new Date(), "org3");
        AuditEvents event = telemetryUtils.getUserslastLoginTelemetryEventData(loginInfo);
        doThrow(new RuntimeException("kafka down")).when(producer).push(anyString(), any());

        RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> telemetryUtils.pushDataToKafka(event, "telemetry-topic"));
        assertEquals("kafka down", thrown.getMessage());
    }
}
