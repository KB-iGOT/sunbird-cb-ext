package org.sunbird.cache;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.logger.CbExtLogger;

import com.fasterxml.jackson.databind.ObjectMapper;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.Response;
import javax.annotation.PostConstruct;

@Component
public class RedisCacheMgr {

    private static int cache_ttl = 84600;

    @Autowired
    private JedisPool jedisPool;

    @Autowired
    private JedisPool jedisDataPopulationPool;

    @Autowired
    private JedisPool jedisUserInsightsPool;

    @Autowired(required = false)
    @Qualifier("userProfileJedisPool")
    private JedisPool userProfileJedisPool;

    /** Key prefix of the per-user hash owned by sunbird-lms-service. */
    public static final String USER_PROFILE_KEY_PREFIX = "userprofile:";

    /** Field of the userprofile:{userId} hash that holds the user's profile JSON. */
    public static final String USER_PROFILE_INFO_FIELD = "info";

    @Autowired
    CbExtServerProperties cbExtServerProperties;

    private CbExtLogger logger = new CbExtLogger(getClass().getName());
    
    ObjectMapper objectMapper = new ObjectMapper();

    private static int questions_cache_ttl = 84600;

    @PostConstruct
    public void postConstruct() {
        this.questions_cache_ttl = cbExtServerProperties.getRedisQuestionsReadTimeOut().intValue();
        if (!StringUtils.isEmpty(cbExtServerProperties.getRedisTimeout())) {
            cache_ttl = Integer.parseInt(cbExtServerProperties.getRedisTimeout());
        }
    }
    public void putCache(String key, Object object, int ttl) {
        try (Jedis jedis = jedisPool.getResource()) {
            String data = objectMapper.writeValueAsString(object);
            jedis.set(Constants.REDIS_COMMON_KEY + key, data);
            jedis.expire(Constants.REDIS_COMMON_KEY + key, ttl);
            logger.debug("Cache_key_value " + Constants.REDIS_COMMON_KEY + key + " is saved in redis");
        } catch (Exception e) {
            logger.error(e);
        }
    }
    public void putCache(String key, Object object) {
        putCache(key,object,cache_ttl);
    }
    public void putInQuestionCache(String key, Object object) {
        try (Jedis jedis = jedisPool.getResource()) {
            String data = objectMapper.writeValueAsString(object);
            jedis.set(Constants.REDIS_COMMON_KEY + key, data);
            jedis.expire(Constants.REDIS_COMMON_KEY + key, questions_cache_ttl);
            logger.debug("Cache_key_value " + Constants.REDIS_COMMON_KEY + key + " is saved in redis");
        } catch (Exception e) {
            logger.error(e);
        }
    }
    public void putStringInCache(String key, String value,int ttl) {
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.set(Constants.REDIS_COMMON_KEY + key, value);
            jedis.expire(Constants.REDIS_COMMON_KEY + key, ttl);
            logger.debug("Cache_key_value " + Constants.REDIS_COMMON_KEY + key + " is saved in redis");
        } catch (Exception e) {
            logger.error(e);
        }
    }

    public void putStringInCache(String key, String value) {
        putStringInCache(key, value, cache_ttl);
    }

    /**
     * Atomically sets {@code key} to {@code value} only if it does not already exist, expiring after
     * {@code ttlInSeconds} (Redis {@code SET key value NX EX ttl}). Returns {@code true} when the key
     * was newly created (the caller acquired the lock), {@code false} when the key already existed.
     * <p>
     * On a Redis error this fails open (returns {@code true}) so a cache outage cannot block the
     * feature that relies on this guard; downstream de-duplication (e.g. the Kafka consumer keyed by
     * user + event + requestId) remains the durable safety net.
     */
    public boolean setIfAbsent(String key, String value, int ttlInSeconds) {
        try (Jedis jedis = jedisPool.getResource()) {
            String result = jedis.set(Constants.REDIS_COMMON_KEY + key, value, "NX", "EX", ttlInSeconds);
            return Constants.OK.equalsIgnoreCase(result);
        } catch (Exception e) {
            logger.error(e);
            return true;
        }
    }

    /**
     * Hash-field variant of {@link #setIfAbsent}: {@code HSETNX} on {@code CB_EXT_<key>} and, when the
     * field was newly created, refreshes the key-level TTL. Redis 6 has no per-field TTL, so that TTL
     * is only a safety net for an abandoned hash; a caller that needs per-field expiry stores a
     * timestamp in the value and filters on read. Fails open (returns true) on Redis errors, same as
     * {@link #setIfAbsent}.
     */
    public boolean hsetIfAbsent(String key, String field, String value, int ttlInSeconds) {
        try (Jedis jedis = jedisPool.getResource()) {
            boolean created = jedis.hsetnx(Constants.REDIS_COMMON_KEY + key, field, value) == 1L;
            if (created) {
                jedis.expire(Constants.REDIS_COMMON_KEY + key, ttlInSeconds);
            }
            return created;
        } catch (Exception e) {
            logger.error(e);
            return true;
        }
    }

    public Map<String, String> hgetAll(String key) {
        try (Jedis jedis = jedisPool.getResource()) {
            return jedis.hgetAll(Constants.REDIS_COMMON_KEY + key);
        } catch (Exception e) {
            logger.error(e);
            return Collections.emptyMap();
        }
    }

    public boolean hdel(String key, String field) {
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.hdel(Constants.REDIS_COMMON_KEY + key, field);
            return true;
        } catch (Exception e) {
            logger.error(e);
            return false;
        }
    }

    public boolean deleteKeyByName(String key) {
        try (Jedis jedis = jedisPool.getResource()) {
        	jedis.del(Constants.REDIS_COMMON_KEY + key);
            logger.debug("Cache_key_value " + Constants.REDIS_COMMON_KEY + key + " is deleted from redis");
            return true;
        } catch (Exception e) {
            logger.error(e);
            return false;
        }
    }

    public boolean deleteAllCBExtKey() {
        try (Jedis jedis = jedisPool.getResource()) {
            String keyPattern = Constants.REDIS_COMMON_KEY + "*";
            Set<String> keys = jedis.keys(keyPattern);
            for (String key : keys) {
            	jedis.del(key);
            }
            logger.info("All Keys starts with " + Constants.REDIS_COMMON_KEY + " is deleted from redis");
            return true;
        } catch (Exception e) {
            logger.error(e);
            return false;
        }
    }

    public String getCache(String key) {
        try (Jedis jedis = jedisPool.getResource()) {
            return jedis.get(Constants.REDIS_COMMON_KEY + key);
        } catch (Exception e) {
            logger.error(e);
            return null;
        }
    }

    /**
     * Same as {@link #hgetAll} but against the raw keyspace (no {@code CB_EXT_} prefix) and the given
     * database {@code index} - for keys written by other services that share this Redis instance
     * directly (e.g. {@code karma-points-processor-v2}'s pending-enrolment hash), as a single
     * {@code HGETALL} on a known key instead of a keyspace-wide {@code SCAN}.
     */
    public Map<String, String> hgetAllRaw(String key, int index) {
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.select(index);
            return jedis.hgetAll(key);
        } catch (Exception e) {
            logger.error(e);
            return Collections.emptyMap();
        }
    }

    public List<String> mget(List<String> fields) {
        try (Jedis jedis = jedisPool.getResource()) {
        	String[] updatedKeys = new String[fields.size()];
            for (int i = 0; i < fields.size(); i++) {
            	updatedKeys[i] = Constants.REDIS_COMMON_KEY + Constants.QUESTION_ID + fields.get(i);
            }
            return jedis.mget(updatedKeys);
        } catch (Exception e) {
            logger.error(e);
        }
        return null;
    }

    public Set<String> getAllKeyNames() {
        try (Jedis jedis = jedisPool.getResource()) {
            String keyPattern = Constants.REDIS_COMMON_KEY + "*";
            return jedis.keys(keyPattern);
        } catch (Exception e) {
            logger.error(e);
            return Collections.emptySet();
        }
    }

    public List<Map<String, Object>> getAllKeysAndValues() {
        List<Map<String, Object>> result = new ArrayList<Map<String, Object>>();
        try (Jedis jedis = jedisPool.getResource()) {
            String keyPattern = Constants.REDIS_COMMON_KEY + "*";
            Map<String, Object> res = new HashMap<>();
            Set<String> keys = jedis.keys(keyPattern);
            if (!keys.isEmpty()) {
                for (String key : keys) {
                    Object entries;
                    entries = jedis.get(key);
                    res.put(key, entries);
                }
                result.add(res);
            }
        } catch (Exception e) {
            logger.error(e);
            return Collections.emptyList();
        }
        return result;
    }
    
    public List<String> hget(String key, int index, String... fields) {
        try (Jedis jedis = jedisDataPopulationPool.getResource()) {
            jedis.select(index);
            return jedis.hmget(key, fields);
        } catch (Exception e) {
            logger.error(e);
            return null;
        }
    }

    public String getCache(String key, Integer index) {
        try (Jedis jedis = jedisPool.getResource()) {
            if (index != null) {
                jedis.select(index);
            }
            return jedis.get(key);
        } catch (Exception e) {
            logger.error(e);
            return null;
        }
    }

    public String getCacheFromDataRedish(String key, Integer index) {
        try (Jedis jedis = jedisDataPopulationPool.getResource()) {
            if (index != null) {
                jedis.select(index);
            }
            return jedis.get(key);
        } catch (Exception e) {
            logger.error(e);
            return null;
        }
    }

    public String getHashedCacheFromDataRedis(String key, Integer index, String field) {
        try (Jedis jedis = jedisDataPopulationPool.getResource()) {
            if (index != null) {
                jedis.select(index);
            }
            return jedis.hget(key,field);
        } catch (Exception e) {
            logger.error(e);
            return null;
        }
    }

    public Map<String, String> getAllHashFieldsFromDataRedis(String key, Integer index) {
        try (Jedis jedis = jedisPool.getResource()) {
            if (index != null) {
                jedis.select(index);
            }
            return jedis.hgetAll(key);
        } catch (Exception e) {
            logger.error(e);
            return Collections.emptyMap();
        }
    }

    public List<String> getListFromDataRedis(String key, Integer index, long start, long end) {
        try (Jedis jedis = jedisPool.getResource()) {
            if (index != null) {
                jedis.select(index);
            }
            return jedis.lrange(key, start, end);
        } catch (Exception e) {
            logger.error(e);
            return Collections.emptyList();
        }
    }

    public String getContentFromCache(String key) {
        try (Jedis jedis = jedisPool.getResource()) {
            return jedis.get(key);
        } catch (Exception e) {
            logger.error(e);
            return null;
        }
    }

    public boolean keyExists(String key) {
        try (Jedis jedis = jedisPool.getResource()) {
            return jedis.exists(Constants.REDIS_COMMON_KEY + key);
        } catch (Exception e) {
            logger.error("An Error Occurred while fetching value from Redis", e);
            return false;
        }
    }

    public boolean valueExists(String key, String value) {
        try (Jedis jedis = jedisPool.getResource()) {
            return jedis.sismember(Constants.REDIS_COMMON_KEY + key, value);
        } catch (Exception e) {
            logger.error("An Error Occurred while fetching value from Redis", e);
            return false;
        }
    }

    public void putCacheAsStringArray(String key, String[] values, Integer ttl) {
        try (Jedis jedis = jedisPool.getResource()) {
            if(null == ttl)
                ttl = cache_ttl;
            jedis.sadd(Constants.REDIS_COMMON_KEY + key, values);
            jedis.expire(Constants.REDIS_COMMON_KEY + key, ttl);
            logger.debug("Cache_key_value " + Constants.REDIS_COMMON_KEY + key + " is saved in redis");
        } catch (Exception e) {
            logger.error("An error occurred while saving data into Redis",e);
        }
    }

    public Set<String> getSetFromCacheAsCommaSeparated(String key) {
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.select(10);
            return jedis.smembers(key);
        } catch (Exception e) {
            logger.error("Failed to fetch Set from Redis cache: ", e);
            return null;
        }
    }

    public void putInBasicProfileCache(String key, Object object, int ttl) {
        try (Jedis jedis = jedisPool.getResource()) {
            String data = objectMapper.writeValueAsString(object);
            jedis.set(Constants.BASIC_PROFILE_KEY + key, data);
            jedis.expire(Constants.BASIC_PROFILE_KEY + key, ttl);
            logger.debug("Cache_key_value " + Constants.BASIC_PROFILE_KEY + key + " is saved in redis");
        } catch (Exception e) {
            logger.error(e);
        }
    }

    /**
     * Drops the whole lms-owned user hash (info/roles/org/login/...) after a direct write to
     * sunbird.user that bypasses lms, so lms repopulates on its next read. No-op when
     * user_profile_redis_host is not configured; never throws.
     */
    public void evictUserProfileCache(String userId) {
        if (userProfileJedisPool == null || StringUtils.isBlank(userId)) {
            return;
        }
        try (Jedis jedis = userProfileJedisPool.getResource()) {
            jedis.del(USER_PROFILE_KEY_PREFIX + userId);
        } catch (Exception e) {
            logger.error("Failed to evict " + USER_PROFILE_KEY_PREFIX + userId + " : " + e.getMessage(), e);
        }
    }

    /**
     * Reads the "info" field of the lms-owned userprofile:{userId} hash for many users in one
     * pipelined round trip. Returns only the users found. Returns an empty map when the
     * user-profile Redis is not configured or the call fails, so callers fall back to Cassandra.
     * Read-only; never throws.
     */
    public Map<String, String> getUserProfileInfo(List<String> userIds) {
        Map<String, String> result = new HashMap<>();
        if (userProfileJedisPool == null || userIds == null || userIds.isEmpty()) {
            return result;
        }
        try (Jedis jedis = userProfileJedisPool.getResource()) {
            Pipeline pipeline = jedis.pipelined();
            Map<String, Response<String>> responses = new HashMap<>();
            for (String userId : userIds) {
                if (StringUtils.isNotBlank(userId) && !responses.containsKey(userId)) {
                    responses.put(userId, pipeline.hget(USER_PROFILE_KEY_PREFIX + userId, USER_PROFILE_INFO_FIELD));
                }
            }
            pipeline.sync();
            for (Map.Entry<String, Response<String>> entry : responses.entrySet()) {
                String info = entry.getValue().get();
                if (StringUtils.isNotBlank(info)) {
                    result.put(entry.getKey(), info);
                }
            }
        } catch (Exception e) {
            logger.error("Failed to read " + USER_PROFILE_KEY_PREFIX + " hashes : " + e.getMessage(), e);
            result.clear();
        }
        return result;
    }

    public boolean deleteKeyByNameV2(String key) {
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.del(key);
            logger.debug("Cache_key_value " + key + " is deleted from redis");
            return true;
        } catch (Exception e) {
            logger.error(e);
            return false;
        }
    }

    /**
     * Serializes and stores an object in the dedicated UserInsights Redis instance under the given key.
     *
     * <p>Uses a raw key (no {@code CB_EXT_} prefix) because this is a purpose-specific Redis instance
     * rather than the shared primary cache. The entry is set with an explicit TTL so stale user-level
     * stats are automatically evicted without manual intervention.</p>
     *
     * @param key    the raw Redis key (e.g. {@code userInsights_{userId}})
     * @param object the object to serialize and cache; must be Jackson-serializable
     * @param ttl    time-to-live in seconds for the cached entry
     * @param index  the Redis database index to select before writing
     */
    public void putCacheToUserInsightsRedis(String key, Object object, int ttl, int index) {
        try (Jedis jedis = jedisUserInsightsPool.getResource()) {
            jedis.select(index);
            String data = objectMapper.writeValueAsString(object);
            jedis.set(key, data);
            jedis.expire(key, ttl);
            logger.debug("[UserInsights Redis] Saved key: " + key);
        } catch (Exception e) {
            logger.error(e);
        }
    }

    /**
     * Retrieves a raw JSON string from the dedicated UserInsights Redis instance for the given key.
     *
     * <p>Selects the specified database index before reading, matching the index used during the write.
     * Returns {@code null} on a cache miss or any connectivity failure — callers are expected to handle
     * a {@code null} return as a signal to fall back to the primary data source (Postgres).</p>
     *
     * @param key   the raw Redis key to look up (e.g. {@code userInsights_{userId}})
     * @param index the Redis database index to select before reading
     * @return the cached JSON string, or {@code null} if not found or an error occurs
     */
    public String getCacheFromUserInsightsRedis(String key, int index) {
        try (Jedis jedis = jedisUserInsightsPool.getResource()) {
            jedis.select(index);
            return jedis.get(key);
        } catch (Exception e) {
            logger.error(e);
            return null;
        }
    }

}
