package org.sunbird.common.helper.cassandra;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.KeyspaceMetadata;
import com.datastax.driver.core.Metadata;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.TableMetadata;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sunbird.common.exceptions.ProjectCommonException;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.PropertiesCache;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CassandraConnectionManagerImplTest {

    private CassandraConnectionManagerImpl manager;
    private String originalConsistencyLevel;

    private static void setStaticField(String name, Object value) throws Exception {
        Field field = CassandraConnectionManagerImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(null, value);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Session> getSessionMap() throws Exception {
        Field field = CassandraConnectionManagerImpl.class.getDeclaredField("cassandraSessionMap");
        field.setAccessible(true);
        return (Map<String, Session>) field.get(null);
    }

    @BeforeEach
    void setUp() throws Exception {
        manager = new CassandraConnectionManagerImpl(mock(org.sunbird.org.service.OrgDesignationBulkUploadConsumer.class));
        setStaticField("cluster", null);
        setStaticField("cassandraSessionMap", new ConcurrentHashMap<String, Session>());
        originalConsistencyLevel = PropertiesCache.getInstance().readProperty(Constants.SUNBIRD_CASSANDRA_CONSISTENCY_LEVEL);
    }

    @AfterEach
    void tearDown() throws Exception {
        setStaticField("cluster", null);
        setStaticField("cassandraSessionMap", new ConcurrentHashMap<String, Session>());
        PropertiesCache.getInstance().saveConfigProperty(Constants.SUNBIRD_CASSANDRA_CONSISTENCY_LEVEL,
                originalConsistencyLevel == null ? "" : originalConsistencyLevel);
    }

    // ---------- getSession ----------

    @Test
    void getSessionReturnsCachedSessionWhenPresent() throws Exception {
        Session cached = mock(Session.class);
        getSessionMap().put("sunbird", cached);

        Session result = manager.getSession("sunbird");

        assertSame(cached, result);
    }

    @Test
    void getSessionCreatesAndCachesWhenAbsent() throws Exception {
        Cluster mockCluster = mock(Cluster.class);
        Session created = mock(Session.class);
        when(mockCluster.connect("sunbird_courses")).thenReturn(created);
        setStaticField("cluster", mockCluster);

        Session result = manager.getSession("sunbird_courses");

        assertSame(created, result);
        assertSame(created, getSessionMap().get("sunbird_courses"));
    }

    // ---------- getTableList ----------

    @Test
    void getTableListReturnsTableNamesFromMetadata() throws Exception {
        Cluster mockCluster = mock(Cluster.class);
        Metadata metadata = mock(Metadata.class);
        KeyspaceMetadata keyspaceMetadata = mock(KeyspaceMetadata.class);
        TableMetadata t1 = mock(TableMetadata.class);
        TableMetadata t2 = mock(TableMetadata.class);
        when(t1.getName()).thenReturn("table_one");
        when(t2.getName()).thenReturn("table_two");
        when(keyspaceMetadata.getTables()).thenReturn(Arrays.asList(t1, t2));
        when(metadata.getKeyspace("sunbird")).thenReturn(keyspaceMetadata);
        when(mockCluster.getMetadata()).thenReturn(metadata);
        setStaticField("cluster", mockCluster);

        List<String> tables = manager.getTableList("sunbird");

        assertEquals(Arrays.asList("table_one", "table_two"), tables);
    }

    // ---------- getConsistencyLevel (private static, invoked via reflection) ----------

    private Object invokeGetConsistencyLevel() throws Exception {
        Method method = CassandraConnectionManagerImpl.class.getDeclaredMethod("getConsistencyLevel");
        method.setAccessible(true);
        return method.invoke(null);
    }

    @Test
    void getConsistencyLevelReturnsNullWhenPropertyBlank() throws Exception {
        PropertiesCache.getInstance().saveConfigProperty(Constants.SUNBIRD_CASSANDRA_CONSISTENCY_LEVEL, "");
        assertNull(invokeGetConsistencyLevel());
    }

    @Test
    void getConsistencyLevelParsesValidLevel() throws Exception {
        PropertiesCache.getInstance().saveConfigProperty(Constants.SUNBIRD_CASSANDRA_CONSISTENCY_LEVEL, "quorum");
        assertEquals(ConsistencyLevel.QUORUM, invokeGetConsistencyLevel());
    }

    @Test
    void getConsistencyLevelReturnsNullForInvalidLevel() throws Exception {
        PropertiesCache.getInstance().saveConfigProperty(Constants.SUNBIRD_CASSANDRA_CONSISTENCY_LEVEL, "not-a-real-level");
        assertNull(invokeGetConsistencyLevel());
    }

    // ---------- createCassandraConnection (fails fast on bad pooling-option properties, no network needed) ----------

    @Test
    void createCassandraConnectionWrapsFailureAsProjectCommonException() throws Exception {
        Method method = CassandraConnectionManagerImpl.class.getDeclaredMethod("createCassandraConnection");
        method.setAccessible(true);
        InvocationTargetException thrown = assertThrows(InvocationTargetException.class, () -> method.invoke(manager));
        assertTrue(thrown.getCause() instanceof ProjectCommonException);
    }

    // ---------- registerShutDownHookV2 ----------

    @Test
    void registerShutDownHookV2RegistersWithoutError() {
        assertDoesNotThrow(() -> manager.registerShutDownHookV2());
    }

    // ---------- ResourceCleanUp ----------

    @Test
    void resourceCleanUpClosesSessionsAndCluster() throws Exception {
        Session session = mock(Session.class);
        getSessionMap().put("sunbird", session);
        Cluster mockCluster = mock(Cluster.class);
        setStaticField("cluster", mockCluster);

        new CassandraConnectionManagerImpl.ResourceCleanUp().run();

        verify(session).close();
        verify(mockCluster).close();
    }

    @Test
    void resourceCleanUpSkipsClusterCloseWhenClusterNull() throws Exception {
        Session session = mock(Session.class);
        getSessionMap().put("sunbird", session);
        setStaticField("cluster", null);

        new CassandraConnectionManagerImpl.ResourceCleanUp().run();

        verify(session).close();
    }

    @Test
    void resourceCleanUpSwallowsExceptionsDuringClose() throws Exception {
        Session session = mock(Session.class);
        doThrow(new RuntimeException("close failed")).when(session).close();
        getSessionMap().put("sunbird", session);

        // Should not throw despite the session failing to close.
        assertDoesNotThrow(() -> new CassandraConnectionManagerImpl.ResourceCleanUp().run());
        verify(session).close();
    }

    // ---------- registerShutDownHook (static) ----------

    @Test
    void registerShutDownHookRegistersWithoutError() {
        assertDoesNotThrow(CassandraConnectionManagerImpl::registerShutDownHook);
    }

    // ---------- createCassandraConnection with valid pooling properties ----------

    private static Properties getConfigProp() throws Exception {
        Field field = PropertiesCache.class.getDeclaredField("configProp");
        field.setAccessible(true);
        return (Properties) field.get(PropertiesCache.getInstance());
    }

    @Test
    void createCassandraConnectionBuildsClusterThenWrapsConnectionFailure() throws Exception {
        Properties configProp = getConfigProp();
        Map<String, String> toRestore = new ConcurrentHashMap<>();
        String[] keys = {
                Constants.CORE_CONNECTIONS_PER_HOST_FOR_LOCAL,
                Constants.MAX_CONNECTIONS_PER_HOST_FOR_LOCAl,
                Constants.CORE_CONNECTIONS_PER_HOST_FOR_REMOTE,
                Constants.MAX_CONNECTIONS_PER_HOST_FOR_REMOTE,
                Constants.MAX_REQUEST_PER_CONNECTION,
                Constants.HEARTBEAT_INTERVAL,
                Constants.POOL_TIMEOUT,
                Constants.CASSANDRA_CONFIG_HOST
        };
        for (String key : keys) {
            Object existing = configProp.getProperty(key);
            if (existing != null) {
                toRestore.put(key, (String) existing);
            }
        }
        try {
            PropertiesCache.getInstance().saveConfigProperty(Constants.CORE_CONNECTIONS_PER_HOST_FOR_LOCAL, "1");
            PropertiesCache.getInstance().saveConfigProperty(Constants.MAX_CONNECTIONS_PER_HOST_FOR_LOCAl, "2");
            PropertiesCache.getInstance().saveConfigProperty(Constants.CORE_CONNECTIONS_PER_HOST_FOR_REMOTE, "1");
            PropertiesCache.getInstance().saveConfigProperty(Constants.MAX_CONNECTIONS_PER_HOST_FOR_REMOTE, "2");
            PropertiesCache.getInstance().saveConfigProperty(Constants.MAX_REQUEST_PER_CONNECTION, "10");
            PropertiesCache.getInstance().saveConfigProperty(Constants.HEARTBEAT_INTERVAL, "30");
            PropertiesCache.getInstance().saveConfigProperty(Constants.POOL_TIMEOUT, "5000");
            PropertiesCache.getInstance().saveConfigProperty(Constants.CASSANDRA_CONFIG_HOST, "127.0.0.1");

            Method method = CassandraConnectionManagerImpl.class.getDeclaredMethod("createCassandraConnection");
            method.setAccessible(true);
            InvocationTargetException thrown = assertThrows(InvocationTargetException.class, () -> method.invoke(manager));
            assertTrue(thrown.getCause() instanceof ProjectCommonException);
        } finally {
            for (String key : keys) {
                if (toRestore.containsKey(key)) {
                    configProp.setProperty(key, toRestore.get(key));
                } else {
                    configProp.remove(key);
                }
            }
        }
    }

    // ---------- addPostConstruct ----------

    @Test
    void addPostConstructPropagatesInitializationFailure() throws Exception {
        Method method = CassandraConnectionManagerImpl.class.getDeclaredMethod("addPostConstruct");
        method.setAccessible(true);
        InvocationTargetException thrown = assertThrows(InvocationTargetException.class, () -> method.invoke(manager));
        assertTrue(thrown.getCause() instanceof ProjectCommonException);
    }
}
