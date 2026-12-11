package org.sunbird.cache;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class DataCacheMgrTest {

    private DataCacheMgr dataCacheMgr;

    @BeforeEach
    void setUp() {
        dataCacheMgr = new DataCacheMgr();
    }

    @Test
    void putAndGetStringFromCacheReturnsStoredValue() {
        dataCacheMgr.putStringInCache("key1", "value1");
        assertEquals("value1", dataCacheMgr.getStringFromCache("key1"));
    }

    @Test
    void getStringFromCacheReturnsEmptyWhenKeyAbsent() {
        assertEquals("", dataCacheMgr.getStringFromCache("missingKey"));
    }

    @Test
    void putAndGetObjectFromCacheReturnsStoredValue() {
        Object value = new HashMap<String, Object>();
        dataCacheMgr.putObjectInCache("objKey", value);
        assertEquals(value, dataCacheMgr.getObjectFromCache("objKey"));
    }

    @Test
    void getObjectFromCacheReturnsNullWhenKeyAbsent() {
        assertNull(dataCacheMgr.getObjectFromCache("missingObjKey"));
    }

    @Test
    void putAndGetContentFromCacheReturnsStoredValue() {
        Map<String, Object> content = new HashMap<>();
        content.put("name", "course");
        dataCacheMgr.putContentInCache("contentKey", content);
        assertEquals(content, dataCacheMgr.getContentFromCache("contentKey"));
    }

    @Test
    void getContentFromCacheReturnsNullWhenKeyAbsent() {
        assertNull(dataCacheMgr.getContentFromCache("missingContentKey"));
    }
}
