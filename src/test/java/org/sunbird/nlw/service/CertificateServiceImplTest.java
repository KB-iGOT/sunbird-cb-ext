package org.sunbird.nlw.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.kafka.core.KafkaTemplate;
import org.sunbird.common.util.CbExtServerProperties;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Note: CertificateServiceImpl builds its event payload with an org.json.JSONObject nested
 * inside a plain java.util.Map, and serializes it with a bare `new ObjectMapper()` (no
 * jackson-datatype-json-org module registered, see the class's `mapper` field). Jackson's
 * default BeanSerializer cannot introspect JSONObject (no conventional bean getters), so
 * serialization always fails with an InvalidDefinitionException (a JsonProcessingException)
 * for this real, un-mocked ObjectMapper - regardless of the publicCert/reissue flags. These
 * tests exercise all four flag combinations (hitting both branches of the two "if"s before
 * the serialization step) and assert the resulting (real, reproducible) exception.
 */
class CertificateServiceImplTest {

    @Mock
    private CbExtServerProperties serverProperties;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private CertificateServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new CertificateServiceImpl();
        setField("serverProperties", serverProperties);
        setField("kafkaTemplate", kafkaTemplate);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = CertificateServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    @Test
    void generateIssueCertificateEvent_publicCertAndReissueTrue_reachesSerializationAndFails() {
        List<String> userIds = Collections.singletonList("user1");

        assertThrows(JsonProcessingException.class, () ->
                service.generateIssueCertificateEvent("batch1", "event1", userIds, 100.0, "user1", 123456789L, true, true));
    }

    @Test
    void generateIssueCertificateEvent_publicCertOnly_reachesSerializationAndFails() {
        List<String> userIds = Collections.singletonList("user1");

        assertThrows(JsonProcessingException.class, () ->
                service.generateIssueCertificateEvent("batch1", "event1", userIds, 100.0, "user1", 123456789L, true, false));
    }

    @Test
    void generateIssueCertificateEvent_reissueOnly_reachesSerializationAndFails() {
        List<String> userIds = Collections.singletonList("user1");

        assertThrows(JsonProcessingException.class, () ->
                service.generateIssueCertificateEvent("batch1", "event1", userIds, 100.0, "user1", 123456789L, false, true));
    }

    @Test
    void generateIssueCertificateEvent_noFlags_reachesSerializationAndFails() {
        List<String> userIds = Collections.singletonList("user2");

        assertThrows(JsonProcessingException.class, () ->
                service.generateIssueCertificateEvent("batch2", "event2", userIds, 50.0, "user2", 987654321L, false, false));
    }

    @Test
    void generateCertificateEventAndPushToKafka_propagatesSerializationFailure_andNeverPushes() {
        assertThrows(IOException.class, () ->
                service.generateCertificateEventAndPushToKafka("user1", "event1", "batch1", 100.0, 123456789L, true, false));

        verify(kafkaTemplate, never()).send(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyString());
    }
}
