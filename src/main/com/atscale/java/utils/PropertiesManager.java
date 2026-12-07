package com.atscale.java.utils;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Properties;
import java.util.List;
import java.util.Arrays;
import java.nio.file.Paths;
import java.util.function.Function;

@SuppressWarnings("unused")
public class PropertiesManager {
    private static final Logger LOGGER = LoggerFactory.getLogger(PropertiesManager.class);
    private final Properties properties = new Properties();

    // Package-private to allow test overrides without unsafe System class mocking
    static Function<String, String> envReader = System::getenv;
    private final String propertiesFileName;
    private final String differentiator;
    private static final PropertiesManager instance = new PropertiesManager();

    private PropertiesManager(){
        if(System.getProperty("systems.properties.file") != null){
            propertiesFileName = System.getProperty("systems.properties.file");
            LOGGER.info("Loading properties file from system property: {}", propertiesFileName);
            differentiator = "-altprops";
        } else {
            propertiesFileName = "systems.properties";
            differentiator = "";
        }

        // If propertiesFileName looks like an explicit filesystem path, try it first
        Path explicitPath = null;
        try {
            Path candidateExplicit = Paths.get(propertiesFileName);
            if (candidateExplicit.isAbsolute() || propertiesFileName.contains("/") || propertiesFileName.contains("\\")) {
                explicitPath = candidateExplicit;
            }
        } catch (Exception e) {
            // ignore - treat as non-path name
        }

        if (explicitPath != null) {
            if (Files.exists(explicitPath) && Files.isRegularFile(explicitPath)) {
                LOGGER.info("Loading properties file from explicit path: {}", explicitPath);
                try (InputStream input = Files.newInputStream(explicitPath)) {
                    properties.load(input);
                    return;
                } catch (IOException e){
                    LOGGER.error("Error loading properties file: {}", e.getMessage());
                    return;
                }
            } else {
                LOGGER.warn("Explicit properties path provided but file not found: {}", explicitPath);
                // fall through to other lookup methods
            }
        }

        // Prefer on-disk target/classes (main resources) before using classpath to avoid picking up test resources
        String userDir = System.getProperty("user.dir");
        if (userDir != null) {
            Path tcCandidate = Paths.get(userDir, "target", "classes", propertiesFileName);
            try {
                if (Files.exists(tcCandidate) && Files.isRegularFile(tcCandidate)) {
                    LOGGER.info("Loading properties file from target/classes (prefer main resources): {}", tcCandidate.toAbsolutePath());
                    try (InputStream input = Files.newInputStream(tcCandidate)) {
                        properties.load(input);
                        return;
                    } catch (IOException e) {
                        LOGGER.error("Error loading properties file from target/classes: {}", e.getMessage());
                        // fall through to classpath / other lookups
                    }
                }
            } catch (Exception e) {
                LOGGER.warn("Error checking target/classes candidate {}: {}", tcCandidate, e.getMessage());
            }
        }

        // Try loading from classpath (works whether resource is in classes or inside jar)
        InputStream classpathStream = getClass().getClassLoader().getResourceAsStream(propertiesFileName);
        if (classpathStream != null) {
            LOGGER.info("Loading properties file from classpath resource: {}", propertiesFileName);
            try (InputStream input = classpathStream) {
                properties.load(input);
                return;
            } catch (IOException e) {
                LOGGER.error("Error loading properties file from classpath: {}", e.getMessage());
                return;
            }
        }

        // Developer-friendly fallbacks: src/main/resources, project root, and current directory
        if (userDir != null) {
            Path srcMain = Paths.get(userDir, "src", "main", "resources", propertiesFileName);
            try {
                if (Files.exists(srcMain) && Files.isRegularFile(srcMain)) {
                    LOGGER.info("Loading properties file from src/main/resources: {}", srcMain.toAbsolutePath());
                    try (InputStream input = Files.newInputStream(srcMain)) {
                        properties.load(input);
                        return;
                    } catch (IOException e) {
                        LOGGER.error("Error loading properties file from src/main/resources: {}", e.getMessage());
                        return;
                    }
                }
            } catch (Exception e) {
                LOGGER.warn("Error checking src/main/resources candidate {}: {}", srcMain, e.getMessage());
            }

            Path projectRoot = Paths.get(userDir, propertiesFileName);
            try {
                if (Files.exists(projectRoot) && Files.isRegularFile(projectRoot)) {
                    LOGGER.info("Loading properties file from project root: {}", projectRoot.toAbsolutePath());
                    try (InputStream input = Files.newInputStream(projectRoot)) {
                        properties.load(input);
                        return;
                    } catch (IOException e) {
                        LOGGER.error("Error loading properties file from project root: {}", e.getMessage());
                        return;
                    }
                }
            } catch (Exception e) {
                LOGGER.warn("Error checking project root candidate {}: {}", projectRoot, e.getMessage());
            }
        }

        // current directory
        Path currentDir = Paths.get("./", propertiesFileName);
        try {
            if (Files.exists(currentDir) && Files.isRegularFile(currentDir)) {
                LOGGER.info("Loading properties file from current directory: {}", currentDir.toAbsolutePath());
                try (InputStream input = Files.newInputStream(currentDir)) {
                    properties.load(input);
                    return;
                } catch (IOException e) {
                    LOGGER.error("Error loading properties file from current directory: {}", e.getMessage());
                    return;
                }
            }
        } catch (Exception e) {
            LOGGER.warn("Error checking current directory candidate {}: {}", currentDir, e.getMessage());
        }

        // If we've reached here the file wasn't found anywhere
        LOGGER.error("Properties file not found: {} (looked on classpath and common filesystem locations)", propertiesFileName);
    }

    public static String getDifferentiator() {
        return instance.differentiator;
    }

    public static List<String> getAtScaleModels(){
        String property = instance.properties.getProperty("atscale.models");
        if (property == null || property.isEmpty()) {
            throw new RuntimeException("atscale.models is not set in properties file: " + instance.propertiesFileName);
        }
        String[] models = property.split("\\s*,\\s*"); // Splits on commas, trims spaces
        LOGGER.info("AtScale models loaded: {}", Arrays.toString(models));
        return Arrays.asList(models);
    }

    public static Long getAtScaleThrottleMs() {
        return Long.parseLong(getProperty("atscale.gatling.throttle.ms", "5"));
    }

    public static Integer getAtScaleXmlaMaxConnectionsPerHost() {
        return Integer.parseInt(getProperty("atscale.xmla.maxConnectionsPerHost", "20"));
    }

    public static String getJdbcUseAggregates() {
        String prop =  getProperty("atscale.jdbc.useAggregates", "true");
        if (prop.equals("true") || prop.equals("false")){
            return prop;
        } else{
            LOGGER.error("Invalid boolean value for atscale.jdbc.useAggregates: {} expected true or false", prop);
            return String.valueOf(true);
        }
    }

    public static String getJdbcGenerateAggregates() {
        String prop =  getProperty("atscale.jdbc.generateAggregates", "false");
        if (prop.equals("true") || prop.equals("false")){
            return prop;
        } else{
            LOGGER.error("Invalid boolean value for atscale.jdbc.generateAggregates: {} expected true or false", prop);
            return String.valueOf(false);
        }
    }

    public static String getJdbcUseLocalCache() {
        // Older READMEs named this atscale.jdbc.useQueryCache. Accept that key when the new one isn't set.
        if (!hasProperty("atscale.jdbc.useLocalCache") && hasProperty("atscale.jdbc.useQueryCache")) {
            LOGGER.warn("atscale.jdbc.useQueryCache is deprecated, use atscale.jdbc.useLocalCache");
            String old = getProperty("atscale.jdbc.useQueryCache");
            if (old.equals("true") || old.equals("false")) {
                return old;
            }
            LOGGER.error("Invalid boolean value for atscale.jdbc.useQueryCache: {} expected true or false", old);
            return String.valueOf(false);
        }
        String prop =  getProperty("atscale.jdbc.useLocalCache", "false");
        if (prop.equals("true") || prop.equals("false")){
            return prop;
        } else{
            LOGGER.error("Invalid boolean value for atscale.jdbc.useLocalCache: {} expected true or false", prop);
            return String.valueOf(false);
        }
    }

    public static String getXmlaUseAggregates() {
        String prop =  getProperty("atscale.xmla.useAggregates", "true");
        if (prop.equals("true") || prop.equals("false")){
            return prop;
        } else{
            LOGGER.error("Invalid boolean value for atscale.xmla.useAggregates: {} expected true or false", prop);
            return String.valueOf(true);
        }
    }

    public static String getXmlaGenerateAggregates() {
        String prop =  getProperty("atscale.xmla.generateAggregates", "false");
        if (prop.equals("true") || prop.equals("false")){
            return prop;
        } else{
            LOGGER.error("Invalid boolean value for atscale.xmla.generateAggregates: {} expected true or false", prop);
            return String.valueOf(false);
        }
    }

    public static String getXmlaUseQueryCache() {
        String prop =  getProperty("atscale.xmla.useQueryCache", "false");
        if (prop.equals("true") || prop.equals("false")){
            return prop;
        } else{
            LOGGER.error("Invalid boolean value for atscale.xmla.useQueryCache: {} expected true or false", prop);
            return String.valueOf(false);
        }
    }

    public static String getXmlaUseAggregateCache() {
        String prop = getProperty("atscale.xmla.useAggregateCache", "true");
        if (prop.equals("true") || prop.equals("false")){
            return prop;
        } else{
            LOGGER.error("Invalid boolean value for atscale.xmla.useAggregateCache: {} expected true or false", prop);
            return String.valueOf(true);
        }
    }

    public static String getAtScalePostgresURL() {
        return getProperty("atscale.postgres.jdbc.url");
    }

    public static String getAtScalePostgresUser() {
        return getProperty("atscale.postgres.jdbc.username");
    }

    public static String getAtScalePostgresPassword() {
        return getProperty("atscale.postgres.jdbc.password");
    }

    public static String getAtScaleJdbcConnection(String model) {
        String key = String.format("atscale.%s.jdbc.url", clean(model));
        return getProperty(key);
    }

    /**
     * Whether each JDBC connection for this model opens with AtScale's `set` statements for cache and
     * aggregates (atscale.MODEL.jdbc.sendAtScaleSettings). When it isn't set, the URL decides: no for a
     * direct Snowflake connection, which doesn't know these settings, and no for Hive (jdbc:hive2), whose
     * driver doesn't split the three statements; yes otherwise. Set it to false for any other non-AtScale
     * endpoint, for example a plain Postgres, Databricks or Trino URL.
     */
    public static boolean getSendAtScaleJdbcSettings(String model, String url) {
        String dflt = String.valueOf(defaultSendAtScaleJdbcSettings(url));
        String key = String.format("atscale.%s.jdbc.sendAtScaleSettings", clean(model));
        String prop = hasProperty(key) ? getProperty(key).trim() : dflt;
        if (prop.equals("true") || prop.equals("false")) {
            return Boolean.parseBoolean(prop);
        }
        LOGGER.error("Invalid boolean value for {}: {} expected true or false, using {}", key, prop, dflt);
        return Boolean.parseBoolean(dflt);
    }

    static boolean defaultSendAtScaleJdbcSettings(String url) {
        String u = StringUtils.trimToEmpty(url);
        return !u.isEmpty()
                && !StringUtils.startsWithIgnoreCase(u, "jdbc:snowflake")
                && !StringUtils.startsWithIgnoreCase(u, "jdbc:hive2");
    }

    public static String getAtScaleJdbcUserName(String model) {
        String key = String.format("atscale.%s.jdbc.username", clean(model));
        return getProperty(key);
    }

    public static String getAtScaleJdbcPassword(String model) {
        String key = String.format("atscale.%s.jdbc.password", clean(model));
        return getProperty(key);
    }

    public static int getAtScaleJdbcMaxPoolSize(String model) {
        String key = String.format("atscale.%s.jdbc.maxPoolSize", clean(model));
        return Integer.parseInt(getProperty(key, "10"));
    }

    public static long getAtScaleJdbcConnectionTimeoutMs() {
        return Long.parseLong(getProperty("atscale.jdbc.connectionTimeout.ms", "30000"));
    }

    public static final int DEFAULT_XMLA_REQUEST_TIMEOUT_SECONDS = 120;

    /** Whether atscale.xmla.requestTimeout.seconds is set (in the properties or as ATSCALE_XMLA_REQUESTTIMEOUT_SECONDS). */
    public static boolean hasXmlaRequestTimeout() {
        return hasProperty("atscale.xmla.requestTimeout.seconds");
    }

    /**
     * How long an XMLA request may take before Gatling fails it (atscale.xmla.requestTimeout.seconds,
     * default 120). A value that isn't a whole number of seconds above 0 stops the run: falling back
     * would fail long queries at 120 s as if the setting had no effect.
     */
    public static int getXmlaRequestTimeoutSeconds() {
        if (!hasXmlaRequestTimeout()) {
            return DEFAULT_XMLA_REQUEST_TIMEOUT_SECONDS;
        }
        String prop = getProperty("atscale.xmla.requestTimeout.seconds");
        try {
            int seconds = Integer.parseInt(prop.trim());
            if (seconds > 0) {
                return seconds;
            }
        } catch (NumberFormatException ignored) {
            // falls through to the error below
        }
        throw new IllegalArgumentException(
                "atscale.xmla.requestTimeout.seconds must be a whole number of seconds above 0, got: " + prop);
    }

    public static int getAtScaleJdbcSocketTimeoutSeconds() {
        return Integer.parseInt(getProperty("atscale.jdbc.socketTimeout.seconds", "60"));
    }

    public static boolean getRedactRawData(String model) {
        String key = String.format("atscale.%s.redactRawdata", clean(model));
        return Boolean.parseBoolean(getProperty(key, "true"));
    }

    public static String getAtScaleXmlaConnection(String model) {
        String key = String.format("atscale.%s.xmla.url", clean(model));
        return getProperty(key);
    }

    public static String getAtScaleXmlaCubeName(String model) {
        String key = String.format("atscale.%s.xmla.cube", clean(model));
        return getProperty(key);
    }

    public static String getAtScaleXmlaCatalogName(String model) {
        String key = String.format("atscale.%s.xmla.catalog", clean(model));
        return getProperty(key);
    }

    public static boolean getLogSqlQueryRows(String model) {
        String key = String.format("atscale.%s.jdbc.log.resultset.rows", clean(model));
        return Boolean.parseBoolean(getProperty(key, "false"));
    }

    public static boolean getLogXmlaResponseBody(String model) {
        String key = String.format("atscale.%s.xmla.log.responsebody", clean(model));
        return Boolean.parseBoolean(getProperty(key, "false"));
    }

    public static boolean isInstallerVersion(String model) {
       return ! isContainerVersion(model);
    }

    public static boolean isContainerVersion(String model) {
       String xmlaConnection = getAtScaleXmlaConnection(model);
       return xmlaConnection.toLowerCase().contains("/engine/xmla");
    }

    public static String getAtScaleXmlaAuthConnection(String model) {
        String key = String.format("atscale.%s.xmla.auth.url", clean(model));
        return getProperty(key);
    }

    public static String getAtScaleXmlaAuthUserName(String model) {
        String key = String.format("atscale.%s.xmla.auth.username", clean(model));
        return getProperty(key);
    }

    public static boolean hasAtScaleXmlaAuthUserName(String model) {
        String key = String.format("atscale.%s.xmla.auth.username", clean(model));
        return hasProperty(key);
    }

    public static String getAtScaleXmlaAuthPassword(String model) {
        String key = String.format("atscale.%s.xmla.auth.password", clean(model));
        return getProperty(key);
    }

    public static boolean hasAtScaleXmlaAuthPassword(String model) {
        String key = String.format("atscale.%s.xmla.auth.password", clean(model));
        return hasProperty(key);
    }



    public static void setCustomProperties(java.util.Map<String, String> customProperties) {
        for (String key : customProperties.keySet()) {
            LOGGER.info("Setting custom property: {} of size {}", key, customProperties.get(key).length());
            instance.properties.setProperty(key, customProperties.get(key));
        }
    }

    // Package-private: for test cleanup only
    static void removeProperties(Collection<String> keys) {
        keys.forEach(instance.properties::remove);
    }

    public static boolean hasProperty(String key) {
        String envVal = envReader.apply(toEnvKey(key));
        if (StringUtils.isNotEmpty(envVal)) return true;
        String property = instance.properties.getProperty(key);
        return StringUtils.isNotEmpty(property);
    }

    public static String getCustomProperty(String propertyName) {
        return getProperty(propertyName);
    }

    private static String getProperty(String key) {
        String envVal = envReader.apply(toEnvKey(key));
        if (envVal != null && !envVal.isEmpty()) {
            LOGGER.info("Using environment variable override for property: {}", key);
            return envVal;
        }
        String property = instance.properties.getProperty(key);
        if (property == null || property.isEmpty()) {
            throw new RuntimeException("Property " + key + " is not set in properties file: " + instance.propertiesFileName);
        }
        return property;
    }

    @SuppressWarnings("all")
    private static String getProperty(String key, String defaultValue) {
        String envVal = envReader.apply(toEnvKey(key));
        if (envVal != null && !envVal.isEmpty()) {
            LOGGER.info("Using environment variable override for property: {}", key);
            return envVal;
        }
        if (!instance.properties.containsKey(key)) {
            LOGGER.warn("Using default value for property {}: {}", key, defaultValue);
        }
        return instance.properties.getProperty(key, defaultValue);
    }

    private static String toEnvKey(String key) {
        return key.replace(".", "_").replace("-", "_").toUpperCase();
    }

    private static String clean(String input) {
        String val = StringUtil.stripQuotes(input);
        return val.replace(" ", "_");
    }
}
