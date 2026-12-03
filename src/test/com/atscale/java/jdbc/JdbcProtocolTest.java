package com.atscale.java.jdbc;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class JdbcProtocolTest {

    @Test
    void atscalePostgresUrlGetsTheCacheAndAggregateSettings() {
        Assertions.assertEquals(
                "set use_local_cache = false; set create_aggregates = false; set use_aggregates = false",
                JdbcProtocol.connectionInitSql("jdbc:postgresql://host:15432/catalog?sslmode=require", "false", "false", "false"));
    }

    @Test
    void valuesAreSentAsGiven() {
        Assertions.assertEquals(
                "set use_local_cache = true; set create_aggregates = false; set use_aggregates = true",
                JdbcProtocol.connectionInitSql("jdbc:postgresql://host:15432/catalog", "true", "false", "true"));
    }

    @Test
    void hiveUrlGetsTheSettings() {
        Assertions.assertNotNull(JdbcProtocol.connectionInitSql("jdbc:hive2://host:11111/catalog", "false", "false", "false"));
    }

    @Test
    void snowflakeUrlGetsNoInitSql() {
        Assertions.assertNull(JdbcProtocol.connectionInitSql("jdbc:snowflake://account.snowflakecomputing.com/?db=X", "false", "false", "false"));
        Assertions.assertNull(JdbcProtocol.connectionInitSql("JDBC:SNOWFLAKE://account.snowflakecomputing.com/", "false", "false", "false"));
    }

    @Test
    void emptyUrlGetsNoInitSql() {
        Assertions.assertNull(JdbcProtocol.connectionInitSql("", "false", "false", "false"));
        Assertions.assertNull(JdbcProtocol.connectionInitSql(null, "false", "false", "false"));
    }
}
