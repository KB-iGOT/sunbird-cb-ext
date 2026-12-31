package org.sunbird.migrate.service.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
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
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.migrate.service.OrgHierarchyServiceClient;

import com.fasterxml.jackson.databind.ObjectMapper;

/** KB-16770: the NMU migration profile write tells network hub, as lms does after its own updates. */
class MigrationProfileUpdateEventTest {

    private static final String TOPIC = "dev.user.profile.update";
    private static final String USER_ID = "user-123";

    private UserMigrationServiceImpl service;
    private Producer kafkaProducer;
    private CassandraOperation cassandraOperation;

    @BeforeEach
    void setUp() {
        service = new UserMigrationServiceImpl(mock(OrgHierarchyServiceClient.class));
        kafkaProducer = mock(Producer.class);
        cassandraOperation = mock(CassandraOperation.class);
        CbExtServerProperties serverConfig = mock(CbExtServerProperties.class);
        OutboundRequestHandlerServiceImpl outbound = mock(OutboundRequestHandlerServiceImpl.class);
        when(serverConfig.getUserProfileUpdateTopic()).thenReturn(TOPIC);
        when(outbound.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(Collections.singletonMap(Constants.RESPONSE_CODE, Constants.OK));
        ReflectionTestUtils.setField(service, "serverConfig", serverConfig);
        ReflectionTestUtils.setField(service, "cassandraOperation", cassandraOperation);
        ReflectionTestUtils.setField(service, "kafkaProducer", kafkaProducer);
        ReflectionTestUtils.setField(service, "redisCacheMgr", mock(RedisCacheMgr.class));
        ReflectionTestUtils.setField(service, "outboundRequestHandlerService", outbound);
        ReflectionTestUtils.setField(service, "mapper", new ObjectMapper());

        Map<String, Object> user = new HashMap<>();
        user.put(Constants.PROFILE_DETAILS_LOWER, "{}");
        user.put(Constants.ROOT_ORG_ID, "root-1");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER), anyMap(), isNull()))
                .thenReturn(Collections.singletonList(user));
    }

    @Test
    void sendsTheEventAfterTheUserRowIsSaved() {
        when(cassandraOperation.updateRecord(anyString(), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(Collections.singletonMap(Constants.RESPONSE, Constants.SUCCESS));

        SBApiResponse response = ReflectionTestUtils.invokeMethod(service, "profileUpdateAfterNMUMigration", "Dept", USER_ID);

        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        verify(kafkaProducer, times(1)).push(TOPIC, Collections.singletonMap(Constants.USER_ID, USER_ID));
    }

    @Test
    void sendsNothingWhenTheWriteFails() {
        when(cassandraOperation.updateRecord(anyString(), eq(Constants.TABLE_USER), anyMap(), anyMap()))
                .thenReturn(Collections.singletonMap(Constants.RESPONSE, Constants.FAILED));

        ReflectionTestUtils.invokeMethod(service, "profileUpdateAfterNMUMigration", "Dept", USER_ID);

        verify(kafkaProducer, never()).push(anyString(), any());
    }
}
