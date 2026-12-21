package org.sunbird.health.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.service.RedisCacheService;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

class HealthServiceImplTest {

    @Mock
    private CassandraOperation cassandraOperation;

    @Mock
    private RedisCacheService redisCacheService;

    private HealthServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new HealthServiceImpl(cassandraOperation, redisCacheService);
    }

    @Test
    void checkHealthStatus_allHealthy_returnsHealthyTrue() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), any(), any()))
                .thenReturn(Collections.singletonList(Map.of("k", "v")));
        SBApiResponse redisResponse = new SBApiResponse();
        redisResponse.setResponseCode(HttpStatus.OK);
        when(redisCacheService.getKeys()).thenReturn(redisResponse);

        SBApiResponse response = service.checkHealthStatus();

        assertEquals(Boolean.TRUE, response.get("healthy"));
        List<?> checks = (List<?>) response.get("checks");
        assertEquals(2, checks.size());
    }

    @Test
    void checkHealthStatus_cassandraUnhealthy_returnsHealthyFalse() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), any(), any()))
                .thenReturn(Collections.emptyList());
        SBApiResponse redisResponse = new SBApiResponse();
        redisResponse.setResponseCode(HttpStatus.OK);
        when(redisCacheService.getKeys()).thenReturn(redisResponse);

        SBApiResponse response = service.checkHealthStatus();

        assertEquals(Boolean.FALSE, response.get("healthy"));
    }

    @Test
    void checkHealthStatus_redisUnhealthy_returnsHealthyFalse() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), any(), any()))
                .thenReturn(Collections.singletonList(Map.of("k", "v")));
        SBApiResponse redisResponse = new SBApiResponse();
        redisResponse.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        when(redisCacheService.getKeys()).thenReturn(redisResponse);

        SBApiResponse response = service.checkHealthStatus();

        assertEquals(Boolean.FALSE, response.get("healthy"));
    }

    @Test
    void checkHealthStatus_exceptionThrown_setsFailedStatus() throws Exception {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), any(), any()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.checkHealthStatus();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertTrue(response.getParams().getErr().contains("db down"));
    }
}
