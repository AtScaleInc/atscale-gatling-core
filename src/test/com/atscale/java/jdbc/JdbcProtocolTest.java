package com.atscale.java.jdbc;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class JdbcProtocolTest {

    @Test
    void settingsAreSentInOneFixedString() {
        Assertions.assertEquals(
                "set use_local_cache = false; set create_aggregates = false; set use_aggregates = false",
                JdbcProtocol.connectionInitSql("false", "false", "false"));
    }

    @Test
    void valuesAreSentAsGiven() {
        Assertions.assertEquals(
                "set use_local_cache = true; set create_aggregates = false; set use_aggregates = true",
                JdbcProtocol.connectionInitSql("true", "false", "true"));
    }
}
