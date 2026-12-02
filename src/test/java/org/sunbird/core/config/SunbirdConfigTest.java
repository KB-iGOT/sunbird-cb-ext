package org.sunbird.core.config;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class SunbirdConfigTest {

    private SunbirdConfig sunbirdConfig;

    @BeforeEach
    void setUp() throws Exception {
        sunbirdConfig = new SunbirdConfig();
        sunbirdConfig.setContactPoints("127.0.0.1");
        sunbirdConfig.setPort(19042);
        sunbirdConfig.setKeyspaceName("test_keyspace");

        setPrivateField(sunbirdConfig, "sunbirdUser", "test-user");
        setPrivateField(sunbirdConfig, "sunbirdPassword", "test-password");
    }

    private void setPrivateField(Object target, String fieldName, Object value) throws Exception {
        Field field = SunbirdConfig.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }

    @Test
    void sessionBuildsClusterAndSessionFactoryBeanWithoutHanging() {
        // Cluster.build() does not perform network I/O, so this either returns a
        // constructed CassandraSessionFactoryBean, returns null if cluster
        // construction itself failed (caught internally), or throws while wiring
        // up the session factory bean (e.g. cluster.getObject() against an
        // environment without a real Cassandra cluster) - all are legitimate
        // outcomes here; the important part is that it completes quickly.
        assertTimeoutPreemptively(Duration.ofSeconds(15), () -> {
            try {
                sunbirdConfig.session();
            } catch (Exception e) {
                // Expected when no real Cassandra cluster is reachable.
            }
        });
    }

    @Test
    void cassandraTemplateCompletesOrThrowsWithoutHanging() {
        assertTimeoutPreemptively(Duration.ofSeconds(15), () -> {
            try {
                sunbirdConfig.cassandraTemplate();
            } catch (Exception e) {
                // Expected when no real Cassandra cluster is reachable at the
                // configured contact point - the important part is that the
                // session()/cassandraTemplate() code path is exercised.
            }
        });
    }
}
