package org.sunbird.org.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;

import java.lang.reflect.Method;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrgHierarchyForNewOrgConsumerTest {

    @Mock private CbExtServerProperties serverProperties;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandler;

    private OrgHierarchyForNewOrgConsumer consumer;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        consumer = new OrgHierarchyForNewOrgConsumer(new ObjectMapper(), serverProperties, outboundRequestHandler);
        setField("maxRetry", "2");
        setField("retryDelays", "1");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = OrgHierarchyForNewOrgConsumer.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(consumer, value);
    }

    @SuppressWarnings("unchecked")
    private <T> T invoke(String methodName, Class<?>[] paramTypes, Object... args) throws Exception {
        Method m = OrgHierarchyForNewOrgConsumer.class.getDeclaredMethod(methodName, paramTypes);
        m.setAccessible(true);
        return (T) m.invoke(consumer, args);
    }

    private String toJson(Map<String, String> map) {
        try {
            return new ObjectMapper().writeValueAsString(map);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // ---------------- processOrgHierarchyCreationForNewOrg ----------------

    @Test
    void processMessage_blankValue_returnsImmediately() {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic", 0, 0, "key", "   ");
        consumer.processOrgHierarchyCreationForNewOrg(consumerRecord);
        verifyNoInteractions(outboundRequestHandler);
    }

    @Test
    void processMessage_validValue_triggersAsyncProcessing() {
        Map<String, String> payload = new HashMap<>();
        payload.put(Constants.SB_ROOT_ORG_ID, "rootOrg1");
        payload.put(Constants.ORG_NAME, "OrgName1");
        payload.put(Constants.ORG_ID, "org1");

        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getFrameworkReadEndpoint()).thenReturn("/framework/read");
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(null);

        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic", 0, 0, "key", toJson(payload));
        consumer.processOrgHierarchyCreationForNewOrg(consumerRecord);

        verify(outboundRequestHandler, timeout(5000)).fetchResult(anyString());
    }

    // ---------------- initiateOrgHierarchyCreationForNewOrg ----------------

    @Test
    void initiate_invalidJson_isCaughtSilently() throws Exception {
        invoke("initiateOrgHierarchyCreationForNewOrg", new Class[]{String.class}, "{not-valid-json");
        verifyNoInteractions(outboundRequestHandler);
    }

    @Test
    void initiate_validationErrors_skipsDownstream() throws Exception {
        Map<String, String> payload = new HashMap<>();
        payload.put(Constants.SB_ROOT_ORG_ID, "rootOrg1");
        // missing orgName, orgId
        invoke("initiateOrgHierarchyCreationForNewOrg", new Class[]{String.class}, toJson(payload));
        verifyNoInteractions(outboundRequestHandler);
    }

    @Test
    void initiate_validMessage_invokesCreateTermAndPublish() throws Exception {
        Map<String, String> payload = new HashMap<>();
        payload.put(Constants.SB_ROOT_ORG_ID, "rootOrg1");
        payload.put(Constants.ORG_NAME, "OrgName1");
        payload.put(Constants.ORG_ID, "org1");

        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getFrameworkReadEndpoint()).thenReturn("/framework/read");
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(null);

        invoke("initiateOrgHierarchyCreationForNewOrg", new Class[]{String.class}, toJson(payload));
        verify(outboundRequestHandler).fetchResult(anyString());
    }

    // ---------------- validateReceivedKafkaMessage ----------------

    @Test
    @SuppressWarnings("unchecked")
    void validate_allPresent_returnsEmpty() throws Exception {
        Map<String, String> input = new HashMap<>();
        input.put(Constants.SB_ROOT_ORG_ID, "r1");
        input.put(Constants.ORG_NAME, "n1");
        input.put(Constants.ORG_ID, "o1");
        List<String> errors = invoke("validateReceivedKafkaMessage", new Class[]{Map.class}, input);
        assertTrue(errors.isEmpty());
    }

    @Test
    @SuppressWarnings("unchecked")
    void validate_allMissing_returnsAllErrors() throws Exception {
        Map<String, String> input = new HashMap<>();
        List<String> errors = invoke("validateReceivedKafkaMessage", new Class[]{Map.class}, input);
        assertEquals(3, errors.size());
    }

    // ---------------- createTermAndPublishFrameworkHierarchy ----------------

    @Test
    void createTerm_blankRequiredField_returnsEarly() {
        Map<String, String> input = new HashMap<>();
        input.put(Constants.SB_ROOT_ORG_ID, "rootOrg1");
        input.put(Constants.ORG_NAME, "");
        input.put(Constants.ORG_ID, "org1");

        consumer.createTermAndPublishFrameworkHierarchy(input);
        verifyNoInteractions(outboundRequestHandler);
    }

    @Test
    void createTerm_categoryLookupFails_returnsEarly() {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getFrameworkReadEndpoint()).thenReturn("/framework/read");
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(null);

        Map<String, String> input = validInput();
        consumer.createTermAndPublishFrameworkHierarchy(input);

        verify(outboundRequestHandler, never()).fetchResultUsingPost(anyString(), any(), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void createTerm_success_publishesFramework() {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getFrameworkReadEndpoint()).thenReturn("/framework/read");
        when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(categoryResponse());

        Map<String, Object> createResp = new HashMap<>();
        createResp.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> publishResp = new HashMap<>();
        publishResp.put("responseCode", "OK");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(createResp, publishResp);

        Map<String, String> input = validInput();
        consumer.createTermAndPublishFrameworkHierarchy(input);

        verify(outboundRequestHandler, timeout(2000).times(2))
                .fetchResultUsingPost(anyString(), any(), any());
    }

    @Test
    void createTerm_allAttemptsFail_logsFailureWithoutThrowing() {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getFrameworkReadEndpoint()).thenReturn("/framework/read");
        when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(categoryResponse());

        Map<String, Object> createResp = new HashMap<>();
        createResp.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(createResp);

        Map<String, String> input = validInput();
        consumer.createTermAndPublishFrameworkHierarchy(input);

        verify(outboundRequestHandler, timeout(2000).times(2))
                .fetchResultUsingPost(anyString(), any(), any());
    }

    @Test
    void createTerm_attemptThrowsException_retriesAndEventuallyFails() {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getFrameworkReadEndpoint()).thenReturn("/framework/read");
        when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(categoryResponse());
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any()))
                .thenThrow(new RuntimeException("km down"));

        Map<String, String> input = validInput();
        consumer.createTermAndPublishFrameworkHierarchy(input);

        verify(outboundRequestHandler, timeout(2000).times(2))
                .fetchResultUsingPost(anyString(), any(), any());
    }

    private Map<String, String> validInput() {
        Map<String, String> input = new HashMap<>();
        input.put(Constants.SB_ROOT_ORG_ID, "rootOrg1");
        input.put(Constants.ORG_NAME, "OrgName1");
        input.put(Constants.ORG_ID, "org1");
        return input;
    }

    private Map<String, Object> categoryResponse() {
        Map<String, Object> category = new HashMap<>();
        category.put(Constants.NAME, "L1");
        Map<String, Object> framework = new HashMap<>();
        framework.put(Constants.CATEGORIES, Collections.singletonList(category));
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FRAMEWORK, framework);
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESULT, result);
        return resp;
    }

    // ---------------- createTermAndPublishFrameworkHierarchy: additional blank-field branches ----------------

    @Test
    void createTerm_sbRootOrgIdBlank_returnsEarly() {
        Map<String, String> input = new HashMap<>();
        input.put(Constants.SB_ROOT_ORG_ID, "");
        input.put(Constants.ORG_NAME, "OrgName1");
        input.put(Constants.ORG_ID, "org1");

        consumer.createTermAndPublishFrameworkHierarchy(input);
        verifyNoInteractions(outboundRequestHandler);
    }

    @Test
    void createTerm_orgIdBlank_returnsEarly() {
        Map<String, String> input = new HashMap<>();
        input.put(Constants.SB_ROOT_ORG_ID, "rootOrg1");
        input.put(Constants.ORG_NAME, "OrgName1");
        input.put(Constants.ORG_ID, "");

        consumer.createTermAndPublishFrameworkHierarchy(input);
        verifyNoInteractions(outboundRequestHandler);
    }

    // ---------------- publishFramework ----------------

    @Test
    void publishFramework_success() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
        Map<String, Object> resp = new HashMap<>();
        resp.put("responseCode", "OK");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(resp);

        invoke("publishFramework", new Class[]{String.class, String.class}, "fw1", "org1");
        verify(outboundRequestHandler).fetchResultUsingPost(anyString(), anyMap(), anyMap());
    }

    @Test
    void publishFramework_nonEmptyResponseWrongCode_logsFailure() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
        Map<String, Object> resp = new HashMap<>();
        resp.put("responseCode", "FAILED");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(resp);

        invoke("publishFramework", new Class[]{String.class, String.class}, "fw1", "org1");
        verify(outboundRequestHandler).fetchResultUsingPost(anyString(), anyMap(), anyMap());
    }

    @Test
    void publishFramework_failure() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(null);

        invoke("publishFramework", new Class[]{String.class, String.class}, "fw1", "org1");
        verify(outboundRequestHandler).fetchResultUsingPost(anyString(), anyMap(), anyMap());
    }

    // ---------------- getCategoryForTermCreation ----------------

    @Test
    void getCategoryForTermCreation_exception_returnsNull() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getFrameworkReadEndpoint()).thenReturn("/framework/read");
        when(outboundRequestHandler.fetchResult(anyString())).thenThrow(new RuntimeException("down"));

        String category = invoke("getCategoryForTermCreation", new Class[]{String.class, int.class}, "fw1", 0);
        assertNull(category);
    }

    @Test
    void getCategoryForTermCreation_emptyResponse_returnsNull() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getFrameworkReadEndpoint()).thenReturn("/framework/read");
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(null);

        String category = invoke("getCategoryForTermCreation", new Class[]{String.class, int.class}, "fw1", 0);
        assertNull(category);
    }

    @Test
    void getCategoryForTermCreation_frameworkMissing_returnsNull() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getFrameworkReadEndpoint()).thenReturn("/framework/read");
        Map<String, Object> result = new HashMap<>();
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESULT, result);
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(resp);

        String category = invoke("getCategoryForTermCreation", new Class[]{String.class, int.class}, "fw1", 0);
        assertNull(category);
    }

    @Test
    void getCategoryForTermCreation_categoriesEmptyOrIndexOutOfRange_returnsNull() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getFrameworkReadEndpoint()).thenReturn("/framework/read");
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(categoryResponse());

        String category = invoke("getCategoryForTermCreation", new Class[]{String.class, int.class}, "fw1", 5);
        assertNull(category);
    }

    @Test
    void getCategoryForTermCreation_success_returnsCategoryName() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getFrameworkReadEndpoint()).thenReturn("/framework/read");
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(categoryResponse());

        String category = invoke("getCategoryForTermCreation", new Class[]{String.class, int.class}, "fw1", 0);
        assertEquals("L1", category);
    }
}
