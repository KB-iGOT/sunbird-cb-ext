package org.sunbird.profile.service;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.user.service.UserUtilityService;

import com.fasterxml.jackson.databind.ObjectMapper;

/** KB-16770: direct sunbird.user writes tell network hub, as lms does after its own updates. */
class ProfileUpdateEventTest {

    private static final String TOPIC = "dev.user.profile.update";
    private static final String USER_ID = "user-123";

    private ProfileServiceImpl profileService;
    private Producer kafkaProducer;
    private CbExtServerProperties serverConfig;

    @BeforeEach
    void setUp() {
        profileService = new ProfileServiceImpl();
        kafkaProducer = mock(Producer.class);
        serverConfig = mock(CbExtServerProperties.class);
        when(serverConfig.getUserProfileUpdateTopic()).thenReturn(TOPIC);
        ReflectionTestUtils.setField(profileService, "kafkaProducer", kafkaProducer);
        ReflectionTestUtils.setField(profileService, "serverConfig", serverConfig);
    }

    @Test
    void sendsUserIdOnTheProfileUpdateTopic() {
        ReflectionTestUtils.invokeMethod(profileService, "sendUserProfileUpdateEvent", USER_ID);

        verify(kafkaProducer, times(1)).push(TOPIC, Collections.singletonMap(Constants.USER_ID, USER_ID));
    }

    @Test
    void blankTopicTurnsTheEventOff() {
        when(serverConfig.getUserProfileUpdateTopic()).thenReturn("");

        ReflectionTestUtils.invokeMethod(profileService, "sendUserProfileUpdateEvent", USER_ID);

        verify(kafkaProducer, never()).push(anyString(), any());
    }

    @Test
    void producerFailureIsNotPropagated() {
        doThrow(new RuntimeException("kafka down")).when(kafkaProducer).push(anyString(), any());

        assertDoesNotThrow(() ->
                ReflectionTestUtils.invokeMethod(profileService, "sendUserProfileUpdateEvent", USER_ID));
    }

    @Test
    @SuppressWarnings("unchecked")
    void externalSystemUpdateSendsTheEventAfterTheUserRowIsSaved() throws Exception {
        AccessTokenValidator tokenValidator = mock(AccessTokenValidator.class);
        UserUtilityService userUtilityService = mock(UserUtilityService.class);
        CassandraOperation cassandraOperation = mock(CassandraOperation.class);
        OutboundRequestHandlerServiceImpl outbound = mock(OutboundRequestHandlerServiceImpl.class);
        ReflectionTestUtils.setField(profileService, "accessTokenValidator", tokenValidator);
        ReflectionTestUtils.setField(profileService, "userUtilityService", userUtilityService);
        ReflectionTestUtils.setField(profileService, "cassandraOperation", cassandraOperation);
        ReflectionTestUtils.setField(profileService, "redisCacheMgr", mock(RedisCacheMgr.class));
        ReflectionTestUtils.setField(profileService, "outboundRequestHandlerService", outbound);
        ReflectionTestUtils.setField(profileService, "mapper", new ObjectMapper());

        when(tokenValidator.fetchUserIdFromAccessToken("token")).thenReturn("admin-1");
        when(userUtilityService.getUsersDataFromLookup("a@b.in", "token"))
                .thenReturn(Collections.singletonMap(Constants.ID, USER_ID));
        doAnswer(inv -> {
            Map<String, Map<String, String>> out = inv.getArgument(2);
            out.put(USER_ID, Collections.singletonMap(Constants.PROFILE_DETAILS_LOWER, "{}"));
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());
        when(cassandraOperation.updateRecord(anyString(), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(Collections.singletonMap(Constants.RESPONSE, Constants.SUCCESS));
        when(outbound.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(Collections.singletonMap(Constants.RESPONSE_CODE, Constants.OK));

        Map<String, Object> body = new HashMap<>();
        body.put(Constants.EMAIL, "a@b.in");
        body.put(Constants.EXTERNAL_SYSTEM, "HRMS");
        body.put(Constants.EXTERNAL_SYSTEM_ID, "E-1");
        profileService.profileExternalSystemUpdate(Collections.singletonMap(Constants.REQUEST, body), "token");

        verify(kafkaProducer, times(1)).push(TOPIC, Collections.singletonMap(Constants.USER_ID, USER_ID));
    }

    @Test
    void externalSystemUpdateSendsNothingWhenTheWriteFails() throws Exception {
        AccessTokenValidator tokenValidator = mock(AccessTokenValidator.class);
        UserUtilityService userUtilityService = mock(UserUtilityService.class);
        CassandraOperation cassandraOperation = mock(CassandraOperation.class);
        ReflectionTestUtils.setField(profileService, "accessTokenValidator", tokenValidator);
        ReflectionTestUtils.setField(profileService, "userUtilityService", userUtilityService);
        ReflectionTestUtils.setField(profileService, "cassandraOperation", cassandraOperation);
        ReflectionTestUtils.setField(profileService, "redisCacheMgr", mock(RedisCacheMgr.class));
        ReflectionTestUtils.setField(profileService, "mapper", new ObjectMapper());
        when(userUtilityService.getUsersDataFromLookup("a@b.in", "token"))
                .thenReturn(Collections.singletonMap(Constants.ID, USER_ID));
        doAnswer(inv -> {
            Map<String, Map<String, String>> out = inv.getArgument(2);
            out.put(USER_ID, Collections.singletonMap(Constants.PROFILE_DETAILS_LOWER, "{}"));
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());
        when(cassandraOperation.updateRecord(anyString(), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(Collections.singletonMap(Constants.RESPONSE, Constants.FAILED));

        Map<String, Object> body = new HashMap<>();
        body.put(Constants.EMAIL, "a@b.in");
        body.put(Constants.EXTERNAL_SYSTEM, "HRMS");
        body.put(Constants.EXTERNAL_SYSTEM_ID, "E-1");
        profileService.profileExternalSystemUpdate(Collections.singletonMap(Constants.REQUEST, body), "token");

        verify(kafkaProducer, never()).push(anyString(), any());
        assertEquals(TOPIC, serverConfig.getUserProfileUpdateTopic());
    }
}
