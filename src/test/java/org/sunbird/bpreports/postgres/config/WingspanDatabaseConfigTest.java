package org.sunbird.bpreports.postgres.config;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.boot.orm.jpa.EntityManagerFactoryBuilder;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.orm.jpa.LocalContainerEntityManagerFactoryBean;
import org.springframework.transaction.PlatformTransactionManager;

import javax.persistence.EntityManagerFactory;
import javax.sql.DataSource;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

class WingspanDatabaseConfigTest {

    @Mock
    private EntityManagerFactoryBuilder entityManagerFactoryBuilder;

    @Mock
    private EntityManagerFactoryBuilder.Builder builder;

    @Mock
    private EntityManagerFactory entityManagerFactory;

    private WingspanDatabaseConfig config;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        config = new WingspanDatabaseConfig();
    }

    @Test
    void wingspanDataSource_buildsDataSource() {
        DataSource dataSource = config.wingspanDataSource();
        assertNotNull(dataSource);
    }

    @Test
    void wingspanEntityManagerFactory_buildsExpectedBean() {
        DataSource dataSource = DataSourceBuilder.create()
                .url("jdbc:postgresql://localhost:5432/test")
                .driverClassName("org.postgresql.Driver")
                .build();
        when(entityManagerFactoryBuilder.dataSource(dataSource)).thenReturn(builder);
        when(builder.packages("org.sunbird.bpreports.postgres.entity")).thenReturn(builder);
        when(builder.persistenceUnit("wingspan")).thenReturn(builder);
        when(builder.build()).thenReturn(new LocalContainerEntityManagerFactoryBean());

        LocalContainerEntityManagerFactoryBean result =
                config.wingspanEntityManagerFactory(entityManagerFactoryBuilder, dataSource);

        assertNotNull(result);
    }

    @Test
    void wingspanTransactionManager_buildsPlatformTransactionManager() {
        PlatformTransactionManager transactionManager = config.wingspanTransactionManager(entityManagerFactory);

        assertNotNull(transactionManager);
        assertTrue(transactionManager instanceof JpaTransactionManager);
    }
}
