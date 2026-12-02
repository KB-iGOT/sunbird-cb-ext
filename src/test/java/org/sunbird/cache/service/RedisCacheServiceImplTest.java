package org.sunbird.cache.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.model.SBApiResponse;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.when;

class RedisCacheServiceImplTest {

    @Mock
    private RedisCacheMgr redisCache;

    private RedisCacheServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new RedisCacheServiceImpl();
        java.lang.reflect.Field field = RedisCacheServiceImpl.class.getDeclaredField("redisCache");
        field.setAccessible(true);
        field.set(service, redisCache);
    }

    @Test
    void deleteCache_success_returnsOk() throws Exception {
        when(redisCache.deleteAllCBExtKey()).thenReturn(true);

        SBApiResponse response = service.deleteCache();

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void deleteCache_noKeys_returnsNotFound() throws Exception {
        when(redisCache.deleteAllCBExtKey()).thenReturn(false);

        SBApiResponse response = service.deleteCache();

        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
    }

    @Test
    void getKeys_success_returnsOk() throws Exception {
        Set<String> keys = new HashSet<>();
        keys.add("key1");
        when(redisCache.getAllKeyNames()).thenReturn(keys);

        SBApiResponse response = service.getKeys();

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void getKeys_empty_returnsNotFound() throws Exception {
        when(redisCache.getAllKeyNames()).thenReturn(Collections.emptySet());

        SBApiResponse response = service.getKeys();

        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
    }

    @Test
    void getKeysAndValues_success_returnsOk() throws Exception {
        List<Map<String, Object>> result = new ArrayList<>();
        result.add(new HashMap<>());
        when(redisCache.getAllKeysAndValues()).thenReturn(result);

        SBApiResponse response = service.getKeysAndValues();

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void getKeysAndValues_empty_returnsNotFound() throws Exception {
        when(redisCache.getAllKeysAndValues()).thenReturn(Collections.emptyList());

        SBApiResponse response = service.getKeysAndValues();

        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
    }
}
