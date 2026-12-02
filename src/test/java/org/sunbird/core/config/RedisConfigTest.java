package org.sunbird.core.config;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sunbird.common.util.CbExtServerProperties;

import java.lang.reflect.Field;

import redis.clients.jedis.JedisPool;

import static org.junit.jupiter.api.Assertions.assertNotNull;

class RedisConfigTest {

    private RedisConfig redisConfig;
    private JedisPool createdPool;
    private JedisPool createdDataPool;
    private JedisPool createdUserInsightsPool;

    @BeforeEach
    void setUp() throws Exception {
        redisConfig = new RedisConfig();
        CbExtServerProperties properties = new CbExtServerProperties();
        properties.setRedisHostName("127.0.0.1");
        properties.setRedisPort("16379");
        properties.setRedisDataHostName("127.0.0.1");
        properties.setRedisDataPort("16380");
        properties.setRedisUserInsightsHostName("127.0.0.1");
        properties.setRedisUserInsightsPort("16381");
        properties.setRedisPoolMaxIdle(10);
        properties.setRedisPoolMaxTotal(20);
        properties.setRedisPoolMinIdle(1);
        properties.setRedisPoolTestOnBorrow(true);
        properties.setRedisPoolTestOnReturn(true);
        properties.setRedisPoolTestWhileIdle(true);
        properties.setRedisPoolMinEvictableIdleTimeMs(60000L);
        properties.setRedisPoolTimeBetweenEvictionRunsMs(30000L);
        properties.setRedisPoolNumTestsPerEvictionRun(3);
        properties.setRedisPoolBlockWhenExhausted(true);

        Field field = RedisConfig.class.getDeclaredField("cbProperties");
        field.setAccessible(true);
        field.set(redisConfig, properties);
    }

    @AfterEach
    void tearDown() {
        if (createdPool != null) {
            createdPool.close();
        }
        if (createdDataPool != null) {
            createdDataPool.close();
        }
        if (createdUserInsightsPool != null) {
            createdUserInsightsPool.close();
        }
    }

    @Test
    void jedisPoolBuildsNonNullPoolWithConfiguredSettings() {
        createdPool = redisConfig.jedisPool();
        assertNotNull(createdPool);
    }

    @Test
    void jedisDataPopulationPoolBuildsNonNullPool() {
        createdDataPool = redisConfig.jedisDataPopulationPool();
        assertNotNull(createdDataPool);
    }

    @Test
    void jedisUserInsightsPoolBuildsNonNullPool() {
        createdUserInsightsPool = redisConfig.jedisUserInsightsPool();
        assertNotNull(createdUserInsightsPool);
    }
}
