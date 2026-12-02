package org.sunbird.cbp.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.Constants;
import org.sunbird.core.config.PropertiesConfig;
import org.sunbird.user.service.UserUtilityService;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CbplanContentConsumerTest {

    @Mock private PropertiesConfig configuration;
    @Mock private OutboundRequestHandlerServiceImpl outboundReqService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private UserUtilityService userService;

    private CbplanContentConsumer consumer;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        consumer = new CbplanContentConsumer();
        setField("configuration", configuration);
        setField("outboundReqService", outboundReqService);
        setField("cassandraOperation", cassandraOperation);
        setField("userService", userService);

        when(configuration.getLmsServiceHost()).thenReturn("http://lms");
        when(configuration.getLmsUserSearchEndPoint()).thenReturn("/search");
        when(configuration.getNotifyServiceHost()).thenReturn("http://notify");
        when(configuration.getNotificationAsyncPath()).thenReturn("/notify/path");
        when(configuration.getSupportEmail()).thenReturn("support@org.com");
        when(configuration.getCbplanContentRequestTemplate()).thenReturn("template1");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = CbplanContentConsumer.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(consumer, value);
    }

    private Object invokePrivate(String methodName, Class<?>[] paramTypes, Object... args) throws Exception {
        Method method = CbplanContentConsumer.class.getDeclaredMethod(methodName, paramTypes);
        method.setAccessible(true);
        return method.invoke(consumer, args);
    }

    private Map<String, Object> searchResponse(String rootOrgId, String email) {
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put(Constants.PRIMARY_EMAIL, email);
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PERSONAL_DETAILS, personalDetails);
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.ROOT_ORG_ID, rootOrgId);
        content.put(Constants.PROFILE_DETAILS, profileDetails);

        Map<String, Object> response = new HashMap<>();
        response.put(Constants.CONTENT, Collections.singletonList(content));
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, response);
        Map<String, Object> apiResp = new HashMap<>();
        apiResp.put(Constants.RESPONSE_CODE, "OK");
        apiResp.put(Constants.RESULT, result);
        return apiResp;
    }

    // ---------- cbplanContentRequestConsumer ----------

    @Test
    void cbplanContentRequestConsumer_invalidJson_handlesExceptionGracefully() {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic", 0, 0, "key", "not-valid-json");
        assertDoesNotThrow(() -> consumer.cbplanContentRequestConsumer(consumerRecord));
    }

    @Test
    void cbplanContentRequestConsumer_validJson_doesNotThrow() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COMPETENCY_INFO, "{}");
        request.put(Constants.PROVIDER_ORG_ID, Collections.singletonList("org1"));
        request.put(Constants.CREATED_BY, "admin1");
        request.put(Constants.MDO_NAME, "MDO1");
        request.put(Constants.DESCRIPTION, "desc");

        ObjectMapper mapper = new ObjectMapper();
        String json = assertDoesNotThrow(() -> mapper.writeValueAsString(request));

        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic", 0, 0, "key", json);
        assertDoesNotThrow(() -> consumer.cbplanContentRequestConsumer(consumerRecord));
    }

    // ---------- getCBPAdminDetails ----------

    @Test
    void getCBPAdminDetails_success_returnsEmails() throws Exception {
        Set<String> orgIds = new HashSet<>(Collections.singletonList("org1"));
        when(outboundReqService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(searchResponse("org1", "admin@org.com"));

        List<String> emails = consumer.getCBPAdminDetails(orgIds);

        assertEquals(1, emails.size());
        assertEquals("admin@org.com", emails.get(0));
    }

    @Test
    void getCBPAdminDetails_noMatchingOrg_throwsException() {
        Set<String> orgIds = new HashSet<>(Collections.singletonList("org2"));
        when(outboundReqService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(searchResponse("org1", "admin@org.com"));

        Exception ex = assertThrows(Exception.class, () -> consumer.getCBPAdminDetails(orgIds));
        assertTrue(ex.getMessage().contains("Failed to find CBP Admin"));
    }

    @Test
    void getCBPAdminDetails_nullApiResponse_throwsException() {
        Set<String> orgIds = new HashSet<>(Collections.singletonList("org1"));
        when(outboundReqService.fetchResultUsingPost(anyString(), any(), anyMap())).thenReturn(null);

        assertThrows(Exception.class, () -> consumer.getCBPAdminDetails(orgIds));
    }

    // ---------- processKafkaMessage (private, invoked via reflection) ----------

    @Test
    void processKafkaMessage_emptyUserMap_logsErrorWithoutThrowing() throws Exception {
        Map<String, Object> competencyInfo = new HashMap<>();
        competencyInfo.put(Constants.CHILDREN, new ArrayList<>());

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COMPETENCY_INFO, new ObjectMapper().writeValueAsString(competencyInfo));
        request.put(Constants.PROVIDER_ORG_ID, Collections.singletonList("org1"));
        request.put(Constants.CREATED_BY, "admin1");
        request.put(Constants.MDO_NAME, "MDO1");
        request.put(Constants.DESCRIPTION, "desc");

        when(userService.getUserDetails(anyList(), anyList())).thenReturn(new HashMap<>());

        assertDoesNotThrow(() -> invokePrivate("processKafkaMessage", new Class<?>[]{Map.class}, request));
        verify(outboundReqService, org.mockito.Mockito.never()).fetchResultUsingPost(anyString(), any(), anyMap());
    }

    @Test
    void processKafkaMessage_happyPath_sendsNotification() throws Exception {
        Map<String, Object> subTheme = new HashMap<>();
        subTheme.put(Constants.NAME, "SubTheme1");
        Map<String, Object> theme = new HashMap<>();
        theme.put(Constants.NAME, "Theme1");
        theme.put(Constants.CHILDREN, Collections.singletonList(subTheme));
        Map<String, Object> competencyInfo = new HashMap<>();
        competencyInfo.put(Constants.NAME, "CompetencyArea1");
        competencyInfo.put(Constants.CHILDREN, Collections.singletonList(theme));

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.COMPETENCY_INFO, new ObjectMapper().writeValueAsString(competencyInfo));
        request.put(Constants.PROVIDER_ORG_ID, Collections.singletonList("org1"));
        request.put(Constants.CREATED_BY, "admin1");
        request.put(Constants.MDO_NAME, "MDO1");
        request.put(Constants.DESCRIPTION, "desc");

        Map<String, Map<String, String>> userMap = new HashMap<>();
        Map<String, String> adminInfo = new HashMap<>();
        adminInfo.put(Constants.EMAIL, "mdoadmin@org.com");
        userMap.put("admin1", adminInfo);
        when(userService.getUserDetails(anyList(), anyList())).thenReturn(userMap);

        when(outboundReqService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(searchResponse("org1", "provider@org.com"));
        when(outboundReqService.fetchResultUsingPost(anyString(), any(), org.mockito.ArgumentMatchers.isNull()))
                .thenReturn(new HashMap<>());

        List<Map<String, Object>> templateRecords = new ArrayList<>();
        Map<String, Object> templateRecord = new HashMap<>();
        templateRecord.put(Constants.TEMPLATE, "Hello $name");
        templateRecords.add(templateRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(templateRecords);

        assertDoesNotThrow(() -> invokePrivate("processKafkaMessage", new Class<?>[]{Map.class}, request));

        verify(outboundReqService).fetchResultUsingPost(anyString(), any(), org.mockito.ArgumentMatchers.isNull());
    }
}
