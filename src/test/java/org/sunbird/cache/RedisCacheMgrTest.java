package org.sunbird.cache;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.util.CbExtServerProperties;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RedisCacheMgrTest {

    @Mock private JedisPool jedisPool;
    @Mock private JedisPool jedisDataPopulationPool;
    @Mock private JedisPool jedisUserInsightsPool;
    @Mock private CbExtServerProperties cbExtServerProperties;
    @Mock private Jedis jedis;
    @Mock private Jedis jedisDataPop;
    @Mock private Jedis jedisUserInsights;

    private RedisCacheMgr redisCacheMgr;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        redisCacheMgr = new RedisCacheMgr();
        setField("jedisPool", jedisPool);
        setField("jedisDataPopulationPool", jedisDataPopulationPool);
        setField("jedisUserInsightsPool", jedisUserInsightsPool);
        setField("cbExtServerProperties", cbExtServerProperties);

        when(jedisPool.getResource()).thenReturn(jedis);
        when(jedisDataPopulationPool.getResource()).thenReturn(jedisDataPop);
        when(jedisUserInsightsPool.getResource()).thenReturn(jedisUserInsights);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = RedisCacheMgr.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(redisCacheMgr, value);
    }

    // ---------- postConstruct ----------

    @Test
    void postConstruct_setsCacheTtlWhenRedisTimeoutProvided() {
        when(cbExtServerProperties.getRedisQuestionsReadTimeOut()).thenReturn(1234);
        when(cbExtServerProperties.getRedisTimeout()).thenReturn("500");

        redisCacheMgr.postConstruct();

        redisCacheMgr.putStringInCache("key1", "value1");
        verify(jedis).expire(anyString(), eqInt(500));
    }

    @Test
    void postConstruct_skipsCacheTtlWhenRedisTimeoutEmpty() {
        when(cbExtServerProperties.getRedisQuestionsReadTimeOut()).thenReturn(1234);
        when(cbExtServerProperties.getRedisTimeout()).thenReturn("");

        redisCacheMgr.postConstruct();

        redisCacheMgr.putInQuestionCache("qkey", "qvalue");
        verify(jedis).expire(anyString(), eqInt(1234));
    }

    private static int eqInt(int value) {
        return org.mockito.ArgumentMatchers.eq(value);
    }

    // ---------- putCache ----------

    @Test
    void putCache_withTtl_success() {
        redisCacheMgr.putCache("key1", "value1", 100);
        verify(jedis).set(anyString(), anyString());
        verify(jedis).expire(anyString(), eqInt(100));
    }

    @Test
    void putCache_withTtl_exceptionIsHandled() {
        doThrow(new RuntimeException("redis down")).when(jedis).set(anyString(), anyString());
        redisCacheMgr.putCache("key1", "value1", 100);
        verify(jedis).set(anyString(), anyString());
    }

    @Test
    void putCache_defaultTtl_success() {
        redisCacheMgr.putCache("key1", "value1");
        verify(jedis).set(anyString(), anyString());
    }

    // ---------- putInQuestionCache ----------

    @Test
    void putInQuestionCache_success() {
        redisCacheMgr.putInQuestionCache("qkey", "qvalue");
        verify(jedis).set(anyString(), anyString());
    }

    @Test
    void putInQuestionCache_exceptionIsHandled() {
        doThrow(new RuntimeException("fail")).when(jedis).set(anyString(), anyString());
        redisCacheMgr.putInQuestionCache("qkey", "qvalue");
        verify(jedis).set(anyString(), anyString());
    }

    // ---------- putStringInCache ----------

    @Test
    void putStringInCache_withTtl_success() {
        redisCacheMgr.putStringInCache("key1", "value1", 50);
        verify(jedis).set(anyString(), eqStr("value1"));
    }

    private static String eqStr(String s) {
        return org.mockito.ArgumentMatchers.eq(s);
    }

    @Test
    void putStringInCache_withTtl_exceptionIsHandled() {
        doThrow(new RuntimeException("fail")).when(jedis).set(anyString(), anyString());
        redisCacheMgr.putStringInCache("key1", "value1", 50);
        verify(jedis).set(anyString(), anyString());
    }

    @Test
    void putStringInCache_defaultTtl_success() {
        redisCacheMgr.putStringInCache("key1", "value1");
        verify(jedis).set(anyString(), anyString());
    }

    // ---------- deleteKeyByName ----------

    @Test
    void deleteKeyByName_success() {
        boolean result = redisCacheMgr.deleteKeyByName("key1");
        assertTrue(result);
        verify(jedis).del(anyString());
    }

    @Test
    void deleteKeyByName_exceptionReturnsFalse() {
        doThrow(new RuntimeException("fail")).when(jedis).del(anyString());
        boolean result = redisCacheMgr.deleteKeyByName("key1");
        assertFalse(result);
    }

    // ---------- deleteAllCBExtKey ----------

    @Test
    void deleteAllCBExtKey_success() {
        Set<String> keys = new HashSet<>();
        keys.add("CB_EXT_key1");
        keys.add("CB_EXT_key2");
        when(jedis.keys(anyString())).thenReturn(keys);

        boolean result = redisCacheMgr.deleteAllCBExtKey();

        assertTrue(result);
        verify(jedis, org.mockito.Mockito.times(2)).del(anyString());
    }

    @Test
    void deleteAllCBExtKey_exceptionReturnsFalse() {
        when(jedis.keys(anyString())).thenThrow(new RuntimeException("fail"));
        boolean result = redisCacheMgr.deleteAllCBExtKey();
        assertFalse(result);
    }

    // ---------- getCache(key) ----------

    @Test
    void getCache_success() {
        when(jedis.get(anyString())).thenReturn("value1");
        String result = redisCacheMgr.getCache("key1");
        assertEquals("value1", result);
    }

    @Test
    void getCache_exceptionReturnsNull() {
        when(jedis.get(anyString())).thenThrow(new RuntimeException("fail"));
        String result = redisCacheMgr.getCache("key1");
        assertNull(result);
    }

    // ---------- mget ----------

    @Test
    void mget_success() {
        when(jedis.mget(any(String[].class))).thenReturn(java.util.Arrays.asList("v1", "v2"));
        List<String> result = redisCacheMgr.mget(java.util.Arrays.asList("f1", "f2"));
        assertEquals(2, result.size());
    }

    @Test
    void mget_exceptionReturnsNull() {
        when(jedis.mget(any(String[].class))).thenThrow(new RuntimeException("fail"));
        List<String> result = redisCacheMgr.mget(java.util.Arrays.asList("f1"));
        assertNull(result);
    }

    // ---------- getAllKeyNames ----------

    @Test
    void getAllKeyNames_success() {
        Set<String> keys = new HashSet<>();
        keys.add("k1");
        when(jedis.keys(anyString())).thenReturn(keys);
        Set<String> result = redisCacheMgr.getAllKeyNames();
        assertEquals(keys, result);
    }

    @Test
    void getAllKeyNames_exceptionReturnsEmptySet() {
        when(jedis.keys(anyString())).thenThrow(new RuntimeException("fail"));
        Set<String> result = redisCacheMgr.getAllKeyNames();
        assertTrue(result.isEmpty());
    }

    // ---------- getAllKeysAndValues ----------

    @Test
    void getAllKeysAndValues_withKeys_success() {
        Set<String> keys = new HashSet<>();
        keys.add("k1");
        when(jedis.keys(anyString())).thenReturn(keys);
        when(jedis.get("k1")).thenReturn("v1");

        List<Map<String, Object>> result = redisCacheMgr.getAllKeysAndValues();

        assertEquals(1, result.size());
        assertEquals("v1", result.get(0).get("k1"));
    }

    @Test
    void getAllKeysAndValues_noKeys_returnsEmptyList() {
        when(jedis.keys(anyString())).thenReturn(new HashSet<>());
        List<Map<String, Object>> result = redisCacheMgr.getAllKeysAndValues();
        assertTrue(result.isEmpty());
    }

    @Test
    void getAllKeysAndValues_exceptionReturnsEmptyList() {
        when(jedis.keys(anyString())).thenThrow(new RuntimeException("fail"));
        List<Map<String, Object>> result = redisCacheMgr.getAllKeysAndValues();
        assertTrue(result.isEmpty());
    }

    // ---------- hget ----------

    @Test
    void hget_success() {
        when(jedisDataPop.hmget(anyString(), (String[]) any())).thenReturn(java.util.Arrays.asList("v1"));
        List<String> result = redisCacheMgr.hget("key1", 2, "f1");
        assertEquals(1, result.size());
        verify(jedisDataPop).select(2);
    }

    @Test
    void hget_exceptionReturnsNull() {
        when(jedisDataPop.hmget(anyString(), (String[]) any())).thenThrow(new RuntimeException("fail"));
        List<String> result = redisCacheMgr.hget("key1", 2, "f1");
        assertNull(result);
    }

    // ---------- getCache(key, index) ----------

    @Test
    void getCacheWithIndex_nullIndex_success() {
        when(jedis.get("key1")).thenReturn("value1");
        String result = redisCacheMgr.getCache("key1", null);
        assertEquals("value1", result);
        verify(jedis, org.mockito.Mockito.never()).select(anyInt());
    }

    @Test
    void getCacheWithIndex_withIndex_success() {
        when(jedis.get("key1")).thenReturn("value1");
        String result = redisCacheMgr.getCache("key1", 3);
        assertEquals("value1", result);
        verify(jedis).select(3);
    }

    @Test
    void getCacheWithIndex_exceptionReturnsNull() {
        when(jedis.get("key1")).thenThrow(new RuntimeException("fail"));
        String result = redisCacheMgr.getCache("key1", null);
        assertNull(result);
    }

    // ---------- getCacheFromDataRedish ----------

    @Test
    void getCacheFromDataRedish_withIndex_success() {
        when(jedisDataPop.get("key1")).thenReturn("value1");
        String result = redisCacheMgr.getCacheFromDataRedish("key1", 2);
        assertEquals("value1", result);
        verify(jedisDataPop).select(2);
    }

    @Test
    void getCacheFromDataRedish_nullIndex_success() {
        when(jedisDataPop.get("key1")).thenReturn("value1");
        String result = redisCacheMgr.getCacheFromDataRedish("key1", null);
        assertEquals("value1", result);
    }

    @Test
    void getCacheFromDataRedish_exceptionReturnsNull() {
        when(jedisDataPop.get("key1")).thenThrow(new RuntimeException("fail"));
        String result = redisCacheMgr.getCacheFromDataRedish("key1", null);
        assertNull(result);
    }

    // ---------- getHashedCacheFromDataRedis ----------

    @Test
    void getHashedCacheFromDataRedis_withIndex_success() {
        when(jedisDataPop.hget("key1", "field1")).thenReturn("value1");
        String result = redisCacheMgr.getHashedCacheFromDataRedis("key1", 1, "field1");
        assertEquals("value1", result);
        verify(jedisDataPop).select(1);
    }

    @Test
    void getHashedCacheFromDataRedis_exceptionReturnsNull() {
        when(jedisDataPop.hget("key1", "field1")).thenThrow(new RuntimeException("fail"));
        String result = redisCacheMgr.getHashedCacheFromDataRedis("key1", null, "field1");
        assertNull(result);
    }

    // ---------- getAllHashFieldsFromDataRedis ----------

    @Test
    void getAllHashFieldsFromDataRedis_withIndex_success() {
        Map<String, String> fields = new java.util.HashMap<>();
        fields.put("f1", "v1");
        when(jedis.hgetAll("key1")).thenReturn(fields);
        Map<String, String> result = redisCacheMgr.getAllHashFieldsFromDataRedis("key1", 1);
        assertEquals(fields, result);
        verify(jedis).select(1);
    }

    @Test
    void getAllHashFieldsFromDataRedis_exceptionReturnsEmptyMap() {
        when(jedis.hgetAll("key1")).thenThrow(new RuntimeException("fail"));
        Map<String, String> result = redisCacheMgr.getAllHashFieldsFromDataRedis("key1", null);
        assertTrue(result.isEmpty());
    }

    // ---------- getListFromDataRedis ----------

    @Test
    void getListFromDataRedis_withIndex_success() {
        when(jedis.lrange("key1", 0, 10)).thenReturn(java.util.Arrays.asList("a", "b"));
        List<String> result = redisCacheMgr.getListFromDataRedis("key1", 1, 0, 10);
        assertEquals(2, result.size());
        verify(jedis).select(1);
    }

    @Test
    void getListFromDataRedis_exceptionReturnsEmptyList() {
        when(jedis.lrange("key1", 0, 10)).thenThrow(new RuntimeException("fail"));
        List<String> result = redisCacheMgr.getListFromDataRedis("key1", null, 0, 10);
        assertTrue(result.isEmpty());
    }

    // ---------- getContentFromCache ----------

    @Test
    void getContentFromCache_success() {
        when(jedis.get("key1")).thenReturn("value1");
        String result = redisCacheMgr.getContentFromCache("key1");
        assertEquals("value1", result);
    }

    @Test
    void getContentFromCache_exceptionReturnsNull() {
        when(jedis.get("key1")).thenThrow(new RuntimeException("fail"));
        String result = redisCacheMgr.getContentFromCache("key1");
        assertNull(result);
    }

    // ---------- keyExists ----------

    @Test
    void keyExists_returnsTrue() {
        when(jedis.exists(anyString())).thenReturn(true);
        assertTrue(redisCacheMgr.keyExists("key1"));
    }

    @Test
    void keyExists_exceptionReturnsFalse() {
        when(jedis.exists(anyString())).thenThrow(new RuntimeException("fail"));
        assertFalse(redisCacheMgr.keyExists("key1"));
    }

    // ---------- valueExists ----------

    @Test
    void valueExists_returnsTrue() {
        when(jedis.sismember(anyString(), anyString())).thenReturn(true);
        assertTrue(redisCacheMgr.valueExists("key1", "value1"));
    }

    @Test
    void valueExists_exceptionReturnsFalse() {
        when(jedis.sismember(anyString(), anyString())).thenThrow(new RuntimeException("fail"));
        assertFalse(redisCacheMgr.valueExists("key1", "value1"));
    }

    // ---------- putCacheAsStringArray ----------

    @Test
    void putCacheAsStringArray_withTtl_success() {
        redisCacheMgr.putCacheAsStringArray("key1", new String[]{"a", "b"}, 60);
        verify(jedis).sadd(anyString(), any(String[].class));
        verify(jedis).expire(anyString(), eqInt(60));
    }

    @Test
    void putCacheAsStringArray_nullTtl_usesDefault() {
        redisCacheMgr.putCacheAsStringArray("key1", new String[]{"a"}, null);
        verify(jedis).sadd(anyString(), any(String[].class));
    }

    @Test
    void putCacheAsStringArray_exceptionIsHandled() {
        doThrow(new RuntimeException("fail")).when(jedis).sadd(anyString(), any(String[].class));
        redisCacheMgr.putCacheAsStringArray("key1", new String[]{"a"}, 10);
        verify(jedis).sadd(anyString(), any(String[].class));
    }

    // ---------- getSetFromCacheAsCommaSeparated ----------

    @Test
    void getSetFromCacheAsCommaSeparated_success() {
        Set<String> members = new HashSet<>();
        members.add("m1");
        when(jedis.smembers("key1")).thenReturn(members);
        Set<String> result = redisCacheMgr.getSetFromCacheAsCommaSeparated("key1");
        assertEquals(members, result);
        verify(jedis).select(10);
    }

    @Test
    void getSetFromCacheAsCommaSeparated_exceptionReturnsNull() {
        when(jedis.smembers("key1")).thenThrow(new RuntimeException("fail"));
        Set<String> result = redisCacheMgr.getSetFromCacheAsCommaSeparated("key1");
        assertNull(result);
    }

    // ---------- putInBasicProfileCache ----------

    @Test
    void putInBasicProfileCache_success() {
        redisCacheMgr.putInBasicProfileCache("key1", "value1", 30);
        verify(jedis).set(anyString(), anyString());
        verify(jedis).expire(anyString(), eqInt(30));
    }

    @Test
    void putInBasicProfileCache_exceptionIsHandled() {
        doThrow(new RuntimeException("fail")).when(jedis).set(anyString(), anyString());
        redisCacheMgr.putInBasicProfileCache("key1", "value1", 30);
        verify(jedis).set(anyString(), anyString());
    }

    // ---------- deleteKeyByNameV2 ----------

    @Test
    void deleteKeyByNameV2_success() {
        boolean result = redisCacheMgr.deleteKeyByNameV2("key1");
        assertTrue(result);
        verify(jedis).del("key1");
    }

    @Test
    void deleteKeyByNameV2_exceptionReturnsFalse() {
        doThrow(new RuntimeException("fail")).when(jedis).del("key1");
        boolean result = redisCacheMgr.deleteKeyByNameV2("key1");
        assertFalse(result);
    }

    // ---------- putCacheToUserInsightsRedis ----------

    @Test
    void putCacheToUserInsightsRedis_success() {
        redisCacheMgr.putCacheToUserInsightsRedis("key1", "value1", 60, 2);
        verify(jedisUserInsights).select(2);
        verify(jedisUserInsights).set(eqStr("key1"), anyString());
        verify(jedisUserInsights).expire("key1", 60);
    }

    @Test
    void putCacheToUserInsightsRedis_exceptionIsHandled() {
        doThrow(new RuntimeException("fail")).when(jedisUserInsights).select(anyInt());
        redisCacheMgr.putCacheToUserInsightsRedis("key1", "value1", 60, 2);
        verify(jedisUserInsights).select(2);
    }

    // ---------- getCacheFromUserInsightsRedis ----------

    @Test
    void getCacheFromUserInsightsRedis_success() {
        when(jedisUserInsights.get("key1")).thenReturn("value1");
        String result = redisCacheMgr.getCacheFromUserInsightsRedis("key1", 2);
        assertEquals("value1", result);
        verify(jedisUserInsights).select(2);
    }

    @Test
    void getCacheFromUserInsightsRedis_exceptionReturnsNull() {
        when(jedisUserInsights.get("key1")).thenThrow(new RuntimeException("fail"));
        String result = redisCacheMgr.getCacheFromUserInsightsRedis("key1", 2);
        assertNull(result);
    }
}
