package com.atscale.java.utils;

import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.*;

import java.util.Collections;
import java.util.List;
import java.util.Map;

public class PropertiesManagerTest {

    // Tests see no real environment variables; a test that needs one sets envReader itself.
    @BeforeEach
    void isolateFromEnvironment() {
        PropertiesManager.envReader = key -> null;
    }

    @AfterEach
    void cleanup() {
        PropertiesManager.envReader = System::getenv;
        PropertiesManager.removeProperties(List.of(
                "test.property", "another.property", "env.only.property", "has.property.test",
                "atscale.jdbc.useLocalCache", "atscale.jdbc.useQueryCache",
                "atscale.Test_Model.jdbc.sendAtScaleSettings", "atscale.xmla.requestTimeout.seconds"
        ));
    }

    // --- setCustomProperties / getCustomProperty ---

    @Test
    void testGetCustomProperty() {
        PropertiesManager.setCustomProperties(Map.of("test.property", "testValue"));
        Assertions.assertEquals("testValue", PropertiesManager.getCustomProperty("test.property"));
    }

    @Test
    void testGetCustomProperties() {
        PropertiesManager.setCustomProperties(Map.of("test.property", "testValue", "another.property", "anotherValue"));
        Assertions.assertEquals("testValue", PropertiesManager.getCustomProperty("test.property"));
        Assertions.assertEquals("anotherValue", PropertiesManager.getCustomProperty("another.property"));
    }

    @Test
    void testCanSetEmptyMapWithoutError() {
        PropertiesManager.setCustomProperties(Collections.emptyMap());
    }

    @Test
    void testGettingNonExistentCustomPropertyThrowsError() {
        Assertions.assertThrows(RuntimeException.class, () ->
                PropertiesManager.getCustomProperty(RandomStringUtils.secure().nextAlphabetic(35))
        );
    }

    // --- env-var override: getProperty ---

    @Test
    void envVarOverridesPropertyFileValue() {
        PropertiesManager.setCustomProperties(Map.of("test.property", "fromFile"));
        PropertiesManager.envReader = key -> key.equals("TEST_PROPERTY") ? "fromEnv" : null;
        Assertions.assertEquals("fromEnv", PropertiesManager.getCustomProperty("test.property"));
    }

    @Test
    void envVarAloneResolvesPropertyWithoutFileEntry() {
        PropertiesManager.envReader = key -> key.equals("ENV_ONLY_PROPERTY") ? "envOnly" : null;
        Assertions.assertEquals("envOnly", PropertiesManager.getCustomProperty("env.only.property"));
    }

    @Test
    void emptyEnvVarDoesNotOverridePropertyFileValue() {
        PropertiesManager.setCustomProperties(Map.of("test.property", "fromFile"));
        PropertiesManager.envReader = key -> "";
        Assertions.assertEquals("fromFile", PropertiesManager.getCustomProperty("test.property"));
    }

    @Test
    void nullEnvVarDoesNotOverridePropertyFileValue() {
        PropertiesManager.setCustomProperties(Map.of("test.property", "fromFile"));
        PropertiesManager.envReader = key -> null;
        Assertions.assertEquals("fromFile", PropertiesManager.getCustomProperty("test.property"));
    }

    // --- env-var override: hasProperty ---

    @Test
    void hasPropertyReturnsTrueWhenKeyInFile() {
        PropertiesManager.setCustomProperties(Map.of("has.property.test", "value"));
        Assertions.assertTrue(PropertiesManager.hasProperty("has.property.test"));
    }

    @Test
    void hasPropertyReturnsFalseWhenKeyAbsent() {
        Assertions.assertFalse(PropertiesManager.hasProperty(RandomStringUtils.secure().nextAlphabetic(35)));
    }

    @Test
    void hasPropertyReturnsTrueWhenEnvVarSetButNotInFile() {
        PropertiesManager.envReader = key -> key.equals("ENV_ONLY_PROPERTY") ? "envOnly" : null;
        Assertions.assertTrue(PropertiesManager.hasProperty("env.only.property"));
    }

    @Test
    void hasPropertyReturnsFalseWhenEnvVarIsEmpty() {
        PropertiesManager.envReader = key -> "";
        Assertions.assertFalse(PropertiesManager.hasProperty(RandomStringUtils.secure().nextAlphabetic(35)));
    }

    // --- toEnvKey mapping ---

    @Test
    void dotsConvertedToUnderscoresAndUppercasedInEnvLookup() {
        // key "a.b.c" should look up env var "A_B_C"
        PropertiesManager.envReader = key -> key.equals("A_B_C") ? "mapped" : null;
        PropertiesManager.setCustomProperties(Map.of("a.b.c", "fromFile"));
        Assertions.assertEquals("mapped", PropertiesManager.getCustomProperty("a.b.c"));
    }

    @Test
    void hyphensConvertedToUnderscoresInEnvLookup() {
        // key "a-b-c" should look up env var "A_B_C"
        PropertiesManager.envReader = key -> key.equals("A_B_C") ? "mapped" : null;
        PropertiesManager.setCustomProperties(Map.of("a-b-c", "fromFile"));
        Assertions.assertEquals("mapped", PropertiesManager.getCustomProperty("a-b-c"));
    }

    // --- JDBC: which endpoints get AtScale's set statements ---

    private static final String PG = "jdbc:postgresql://host:15432/catalog?sslmode=require";

    @Test
    void atscalePostgresUrlGetsTheSettingsByDefault() {
        PropertiesManager.envReader = key -> null;
        Assertions.assertTrue(PropertiesManager.getSendAtScaleJdbcSettings("Test Model", PG));
    }

    @Test
    void snowflakeHiveAndEmptyUrlsGetNoSettingsByDefault() {
        PropertiesManager.envReader = key -> null;
        Assertions.assertFalse(PropertiesManager.getSendAtScaleJdbcSettings("Test Model", "jdbc:snowflake://account.snowflakecomputing.com/?db=X"));
        Assertions.assertFalse(PropertiesManager.getSendAtScaleJdbcSettings("Test Model", "  JDBC:SNOWFLAKE://account.snowflakecomputing.com/"));
        Assertions.assertFalse(PropertiesManager.getSendAtScaleJdbcSettings("Test Model", "jdbc:hive2://host:11111/catalog"));
        Assertions.assertFalse(PropertiesManager.getSendAtScaleJdbcSettings("Test Model", ""));
        Assertions.assertFalse(PropertiesManager.getSendAtScaleJdbcSettings("Test Model", null));
    }

    @Test
    void modelPropertyOverridesTheUrlDefault() {
        PropertiesManager.envReader = key -> null;
        PropertiesManager.setCustomProperties(Map.of("atscale.Test_Model.jdbc.sendAtScaleSettings", "false"));
        Assertions.assertFalse(PropertiesManager.getSendAtScaleJdbcSettings("Test Model", PG));
        PropertiesManager.setCustomProperties(Map.of("atscale.Test_Model.jdbc.sendAtScaleSettings", "true"));
        Assertions.assertTrue(PropertiesManager.getSendAtScaleJdbcSettings("Test Model", "jdbc:hive2://host:11111/catalog"));
    }

    @Test
    void invalidModelPropertyFallsBackToTheUrlDefault() {
        PropertiesManager.envReader = key -> null;
        PropertiesManager.setCustomProperties(Map.of("atscale.Test_Model.jdbc.sendAtScaleSettings", "yes"));
        Assertions.assertTrue(PropertiesManager.getSendAtScaleJdbcSettings("Test Model", PG));
    }

    @Test
    void oldUseQueryCacheKeyIsReadWhenUseLocalCacheIsUnset() {
        PropertiesManager.envReader = key -> null;
        PropertiesManager.setCustomProperties(Map.of("atscale.jdbc.useQueryCache", "true"));
        Assertions.assertEquals("true", PropertiesManager.getJdbcUseLocalCache());
    }

    @Test
    void useLocalCacheWinsOverTheOldKey() {
        PropertiesManager.envReader = key -> null;
        PropertiesManager.setCustomProperties(Map.of("atscale.jdbc.useQueryCache", "true", "atscale.jdbc.useLocalCache", "false"));
        Assertions.assertEquals("false", PropertiesManager.getJdbcUseLocalCache());
    }

    // --- atscale.xmla.requestTimeout.seconds ---

    @Test
    void xmlaRequestTimeoutDefaultsTo120Seconds() {
        PropertiesManager.envReader = key -> null;
        Assertions.assertFalse(PropertiesManager.hasXmlaRequestTimeout());
        Assertions.assertEquals(120, PropertiesManager.getXmlaRequestTimeoutSeconds());
    }

    @Test
    void xmlaRequestTimeoutIsReadFromTheProperty() {
        PropertiesManager.envReader = key -> null;
        PropertiesManager.setCustomProperties(Map.of("atscale.xmla.requestTimeout.seconds", "300"));
        Assertions.assertTrue(PropertiesManager.hasXmlaRequestTimeout());
        Assertions.assertEquals(300, PropertiesManager.getXmlaRequestTimeoutSeconds());
    }

    @Test
    void xmlaRequestTimeoutStopsOnInvalidValues() {
        PropertiesManager.envReader = key -> null;
        for (String bad : List.of("abc", "0", "-5", "2.5", "600s", "5m")) {
            PropertiesManager.setCustomProperties(Map.of("atscale.xmla.requestTimeout.seconds", bad));
            IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    PropertiesManager::getXmlaRequestTimeoutSeconds, bad);
            Assertions.assertTrue(e.getMessage().endsWith(bad), e.getMessage());
        }
    }

    @Test
    void xmlaRequestTimeoutEnvVarOverride() {
        PropertiesManager.envReader = key -> key.equals("ATSCALE_XMLA_REQUESTTIMEOUT_SECONDS") ? "600" : null;
        Assertions.assertEquals(600, PropertiesManager.getXmlaRequestTimeoutSeconds());
    }
}
