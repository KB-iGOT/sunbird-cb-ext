package org.sunbird.core.config;

import org.elasticsearch.client.RestHighLevelClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sunbird.common.util.CbExtServerProperties;

import static org.junit.jupiter.api.Assertions.assertNotNull;

class EsConfigTest {

    private CbExtServerProperties configuration;
    private EsConfig esConfig;

    @BeforeEach
    void setUp() {
        configuration = new CbExtServerProperties();
        configuration.setEsHostList("localhost:9200");
        configuration.setEsUser("esUser");
        configuration.setEsPassword("esPass");
        configuration.setSbEsHostList("localhost:9201");
        configuration.setSbEsUser("sbUser");
        configuration.setSbEsPassword("sbPass");
        configuration.setUserESHostList("localhost:9202");
        configuration.setUserESUserName("userEsUser");
        configuration.setUserESPassword("userEsPass");

        esConfig = new EsConfig(configuration);
    }

    @Test
    void getCbEsRestClient_buildsClient() {
        RestHighLevelClient client = esConfig.getCbEsRestClient(configuration);
        assertNotNull(client);
    }

    @Test
    void getSbESRestClient_buildsClient() {
        RestHighLevelClient client = esConfig.getSbESRestClient(configuration);
        assertNotNull(client);
    }

    @Test
    void getUserESRestClient_buildsClient() {
        RestHighLevelClient client = esConfig.getUserESRestClient(configuration);
        assertNotNull(client);
    }

    @Test
    void getCbEsRestClient_multipleHosts_buildsClient() {
        configuration.setEsHostList("localhost:9200,localhost:9203");
        RestHighLevelClient client = esConfig.getCbEsRestClient(configuration);
        assertNotNull(client);
    }
}
