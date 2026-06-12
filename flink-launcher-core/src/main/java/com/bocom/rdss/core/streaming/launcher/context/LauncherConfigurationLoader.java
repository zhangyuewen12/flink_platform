/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.bocom.rdss.core.streaming.launcher.context;

import com.bocom.rdss.core.streaming.launcher.api.JobType;
import com.bocom.rdss.core.streaming.launcher.discovery.FlinkSqlFunctionDiscovery;
import com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.catalog.hive.HiveCatalog;

import org.snakeyaml.engine.v2.api.Load;
import org.snakeyaml.engine.v2.api.LoadSettings;

import java.io.InputStream;
import java.net.URL;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

public final class LauncherConfigurationLoader {

  public static final String JOB_CONFIG_RESOURCE_DIR_OPTION = "job.config.resource.dir";
  private static final String SQL_OPTION = "sql";
  private static final String JOB_TYPE_KEY = "job.type";
  private static final String JOB_JOB_TYPE_KEY = "job.jobType";
  private static final String APP_TYPE_KEY = "app.type";
  private static final String APP_JOB_TYPE_KEY = "app.jobType";
  private static final String FLINK_PROPERTY_PREFIX = "flink.property.";
  private static final String FLINK_TABLE_PREFIX = "flink.table.";
  private static final String APP_PREFIX = "app.";
  private static final String SQL_PREFIX = "sql.";
  private static final String SOURCE_PREFIX = "source.";
  private static final String SINK_PREFIX = "sink.";
  private static final String STREAMING_PROFILE_ACTIVE_KEY = "streaming.profiles.active";
  private static final String DEFAULT_PROFILE = "dev";
  private static final String DEV_PROFILE = "dev";
  private static final String LOCAL_EXECUTION_TARGET = "local";
  private static final String YARN_APPLICATION_EXECUTION_TARGET = "yarn-application";
  private static final String TABLE_CATALOG_OPTION = "flink.table.catalog";
  private static final String TABLE_DATABASE_OPTION = "flink.table.database";
  private static final String TABLE_HIVE_VERSION_OPTION = "flink.table.hive.version";
  private static final String TABLE_HIVE_VERSION_LEGACY_OPTION = "flink.table.hive-version";
  private static final String TABLE_CATALOG_KEY = "catalog";
  private static final String TABLE_DATABASE_KEY = "database";
  private static final String TABLE_HIVE_VERSION_KEY = "hive.version";
  private static final String TABLE_HIVE_VERSION_LEGACY_KEY = "hive-version";
  private static final String DEFAULT_HIVE_DATABASE = "default";
  private static final String DEV_HIVE_SITE_RESOURCE = "dev/hive-site.xml";

  private LauncherConfigurationLoader() {}

  static LauncherConfiguration loadStreaming(String[] args) {
    return load(args, false);
  }

  static LauncherConfiguration loadTable(String[] args) {
    return load(args, true);
  }

  static LauncherConfiguration loadStreamTable(String[] args) {
    return load(args, true);
  }

  public static JobLaunchSpec loadJobSpec(String[] args) {
    String[] safeArgs = args == null ? new String[0] : args;
    ParameterTool cli = ParameterTool.fromArgs(safeArgs);
    String jobName = requireCliJobName(cli);
    Map<String, String> rawConfig = parseConfig(cli);
    JobType jobType = resolveJobType(rawConfig);
    return new JobLaunchSpec(jobName, jobType);
  }

  static String resolveAppName(ParameterTool parameterTool, String preferredName) {
    if (preferredName != null && !preferredName.trim().isEmpty()) {
      return preferredName;
    }
    return parameterTool.get(UnifiedJobMain.JOB_NAME_OPTION);
  }

  static void applyPipelineName(TableConfig tableConfig, ParameterTool parameterTool) {
    String appName = resolveAppName(parameterTool, null);
    if (appName != null && !appName.trim().isEmpty()) {
      tableConfig.getConfiguration().setString(PipelineOptions.NAME, appName);
    }
  }

  static EnvironmentSettings createStreamingSettings(LauncherConfiguration configuration) {
    EnvironmentSettings.Builder builder = createEnvironmentSettingsBuilder(configuration);
    return builder.inStreamingMode().build();
  }

  static Configuration tableEnvironmentConfiguration(LauncherConfiguration configuration) {
    Configuration tableEnvironmentConfiguration = new Configuration();
    tableEnvironmentConfiguration.addAll(configuration.flinkConfiguration());
    tableEnvironmentConfiguration.addAll(configuration.tableConfiguration());
    return tableEnvironmentConfiguration;
  }

  static void configureTableEnvironment(
      TableEnvironment tableEnvironment,
      LauncherConfiguration configuration,
      TableSqlEnvConfigFunction tableConfig,
      String failureMessage) {
    ParameterTool parameter = configuration.runtimeParameters();
    tableEnvironment.getConfig().addConfiguration(tableEnvironmentConfiguration(configuration));
    applyPipelineName(tableEnvironment.getConfig(), parameter);
    registerHiveCatalogIfNecessary(tableEnvironment, configuration);
    FlinkSqlFunctionDiscovery.registerFunctions(tableEnvironment);
    try {
      if (tableConfig != null) {
        tableConfig.configuration(tableEnvironment.getConfig(), parameter);
      }
    } catch (Exception e) {
      throw new IllegalStateException(failureMessage, e);
    }
  }

  static void registerHiveCatalogIfNecessary(
      TableEnvironment tableEnvironment, LauncherConfiguration configuration) {
    ParameterTool runtimeParameters = configuration.runtimeParameters();
    Configuration tableConfiguration = configuration.tableConfiguration();
    String catalogName =
        getTableOption(
            runtimeParameters, tableConfiguration, TABLE_CATALOG_OPTION, TABLE_CATALOG_KEY, null);
    if (isBlank(catalogName)) {
      return;
    }

    String defaultDatabase =
        getTableOption(
            runtimeParameters,
            tableConfiguration,
            TABLE_DATABASE_OPTION,
            TABLE_DATABASE_KEY,
            DEFAULT_HIVE_DATABASE);
    String hiveVersion =
        getFirstTableOption(
            runtimeParameters,
            tableConfiguration,
            null,
            TABLE_HIVE_VERSION_OPTION,
            TABLE_HIVE_VERSION_LEGACY_OPTION,
            TABLE_HIVE_VERSION_KEY,
            TABLE_HIVE_VERSION_LEGACY_KEY);

    String normalizedCatalogName = catalogName.trim();
    String normalizedDatabase =
        isBlank(defaultDatabase) ? DEFAULT_HIVE_DATABASE : defaultDatabase.trim();
    String hiveConfDir = resolveHiveConfDir();
    try {
      HiveCatalog hiveCatalog =
          isBlank(hiveVersion)
              ? new HiveCatalog(normalizedCatalogName, normalizedDatabase, hiveConfDir)
              : new HiveCatalog(
                  normalizedCatalogName, normalizedDatabase, hiveConfDir, hiveVersion.trim());
      tableEnvironment.registerCatalog(normalizedCatalogName, hiveCatalog);
      tableEnvironment.useCatalog(normalizedCatalogName);
      tableEnvironment.useDatabase(normalizedDatabase);
    } catch (Exception e) {
      throw new IllegalStateException(
          "Failed to register Hive catalog: " + normalizedCatalogName, e);
    }
  }

  private static LauncherConfiguration load(String[] args, boolean includeTableConfig) {
    String[] safeArgs = args == null ? new String[0] : args;
    ParameterTool cli = ParameterTool.fromArgs(safeArgs);
    requireCliJobName(cli);
    Map<String, String> rawConfig = parseConfig(cli);

    Map<String, String> flinkConfig = extractByPrefix(rawConfig, FLINK_PROPERTY_PREFIX);
    Map<String, String> appConfig = extractByPrefix(rawConfig, APP_PREFIX);
    Map<String, String> tableConfig =
        includeTableConfig
            ? extractByPrefix(rawConfig, FLINK_TABLE_PREFIX)
            : Collections.emptyMap();
    Map<String, String> sqlConfig =
        includeTableConfig ? extractByPrefix(rawConfig, SQL_PREFIX) : Collections.emptyMap();
    Map<String, String> connectorConfig = extractConnectorConfig(rawConfig);
    Map<String, String> jobConfig = extractJobRuntimeParameters(rawConfig, cli);

    ParameterTool runtimeParameters =
        ParameterTool.fromSystemProperties()
            .mergeWith(ParameterTool.fromMap(jobConfig))
            .mergeWith(ParameterTool.fromMap(appConfig))
            .mergeWith(ParameterTool.fromMap(sqlConfig))
            .mergeWith(cli);

    applyDefaultDeploymentOptions(flinkConfig);

    if (includeTableConfig && cli.has(SQL_OPTION)) {
      runtimeParameters =
          runtimeParameters.mergeWith(
              ParameterTool.fromMap(
                  Collections.singletonMap(SQL_OPTION, unzipSafely(cli.get(SQL_OPTION)))));
    }

    return new LauncherConfiguration(
        runtimeParameters,
        Configuration.fromMap(flinkConfig),
        Configuration.fromMap(tableConfig),
        connectorConfig);
  }

  private static Map<String, String> extractJobRuntimeParameters(
      Map<String, String> rawConfig, ParameterTool cli) {
    Map<String, String> jobConfig = new LinkedHashMap<>();
    String jobName = requireCliJobName(cli);
    jobConfig.put(UnifiedJobMain.JOB_NAME_OPTION, jobName);
    jobConfig.put(JOB_CONFIG_RESOURCE_DIR_OPTION, jobConfigResourceDir(jobName));
    String jobType =
        firstNonBlank(rawConfig, JOB_TYPE_KEY, JOB_JOB_TYPE_KEY, APP_TYPE_KEY, APP_JOB_TYPE_KEY);
    if (!isBlank(jobType)) {
      jobConfig.put("jobType", jobType);
    }
    return jobConfig;
  }

  private static void applyDefaultDeploymentOptions(Map<String, String> flinkConfig) {
    String executionTarget =
        isDevProfile() ? LOCAL_EXECUTION_TARGET : YARN_APPLICATION_EXECUTION_TARGET;
    flinkConfig.put(DeploymentOptions.TARGET.key(), executionTarget);
    flinkConfig.putIfAbsent(DeploymentOptions.ATTACHED.key(), "true");
  }

  private static boolean isDevProfile() {
    return DEV_PROFILE.equalsIgnoreCase(activeProfile());
  }

  private static String activeProfile() {
    return System.getProperty(STREAMING_PROFILE_ACTIVE_KEY, DEFAULT_PROFILE);
  }

  private static Map<String, String> parseConfig(ParameterTool cli) {
    return loadClasspathConfig(cli.get(UnifiedJobMain.JOB_NAME_OPTION));
  }

  private static JobType resolveJobType(Map<String, String> rawConfig) {
    String jobType =
        firstNonBlank(rawConfig, JOB_TYPE_KEY, JOB_JOB_TYPE_KEY, APP_TYPE_KEY, APP_JOB_TYPE_KEY);
    if (isBlank(jobType)) {
      throw new IllegalArgumentException(
          "Missing job.type in application config. Supported values: datastream, flinksql");
    }
    String normalized = jobType.trim().toLowerCase().replace("-", "").replace("_", "");
    switch (normalized) {
      case "datastream":
      case "streaming":
        return JobType.DATA_STREAM;
      case "flinksql":
      case "sql":
      case "table":
        return JobType.SQL;
      case "streamtable":
      case "streamtablesql":
        return JobType.STREAM_TABLE;
      default:
        throw new IllegalArgumentException(
            "Unsupported job.type: " + jobType + ". Supported values: datastream, flinksql");
    }
  }

  private static String firstNonBlank(Map<String, String> config, String... keys) {
    for (String key : keys) {
      String value = config.get(key);
      if (!isBlank(value)) {
        return value;
      }
    }
    return null;
  }

  private static boolean isBlank(String value) {
    return value == null || value.trim().isEmpty();
  }

  private static Map<String, String> loadClasspathConfig(String jobName) {
    requireJobName(jobName);

    String resourcePath = jobConfigResourceDir(jobName) + "/application.yaml";
    ClassLoader classLoader = LauncherConfigurationLoader.class.getClassLoader();
    InputStream resourceStream = classLoader.getResourceAsStream(resourcePath);
    if (resourceStream == null) {
      throw new IllegalArgumentException(
          "Config file not found. Please set --"
              + UnifiedJobMain.JOB_NAME_OPTION
              + " and provide classpath resource "
              + resourcePath);
    }

    try (InputStream inputStream = resourceStream) {
      return readYamlConfig(inputStream);
    } catch (Exception e) {
      throw new IllegalArgumentException("Failed to load classpath config: " + resourcePath, e);
    }
  }

  public static String jobConfigResourceDir(String jobName) {
    return "stream/" + jobName;
  }

  private static String requireCliJobName(ParameterTool cli) {
    return requireJobName(cli.get(UnifiedJobMain.JOB_NAME_OPTION));
  }

  private static String requireJobName(String jobName) {
    if (isBlank(jobName)) {
      throw new IllegalArgumentException(
          "Missing required argument: --" + UnifiedJobMain.JOB_NAME_OPTION);
    }
    return jobName.trim();
  }

  private static Map<String, String> extractByPrefix(Map<String, String> config, String prefix) {
    Map<String, String> extracted = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : config.entrySet()) {
      if (entry.getKey().startsWith(prefix) && entry.getValue() != null) {
        extracted.put(entry.getKey().substring(prefix.length()), entry.getValue());
      }
    }
    return extracted;
  }

  private static Map<String, String> extractConnectorConfig(Map<String, String> config) {
    Map<String, String> extracted = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : config.entrySet()) {
      String key = entry.getKey();
      if ((key.startsWith(SOURCE_PREFIX) || key.startsWith(SINK_PREFIX))
          && entry.getValue() != null) {
        extracted.put(key, entry.getValue());
      }
    }
    return extracted;
  }

  private static EnvironmentSettings.Builder createEnvironmentSettingsBuilder(
      LauncherConfiguration configuration) {
    return EnvironmentSettings.newInstance()
        .withConfiguration(tableEnvironmentConfiguration(configuration));
  }

  private static String getTableOption(
      ParameterTool runtimeParameters,
      Configuration tableConfiguration,
      String cliKey,
      String tableKey,
      String defaultValue) {
    String cliValue = runtimeParameters.get(cliKey);
    if (cliValue != null) {
      return cliValue;
    }
    return tableConfiguration.getString(tableKey, defaultValue);
  }

  private static String getFirstTableOption(
      ParameterTool runtimeParameters,
      Configuration tableConfiguration,
      String defaultValue,
      String primaryCliKey,
      String secondaryCliKey,
      String primaryTableKey,
      String secondaryTableKey) {
    String value = runtimeParameters.get(primaryCliKey);
    if (!isBlank(value)) {
      return value;
    }
    value = runtimeParameters.get(secondaryCliKey);
    if (!isBlank(value)) {
      return value;
    }
    value = tableConfiguration.getString(primaryTableKey, null);
    if (!isBlank(value)) {
      return value;
    }
    return tableConfiguration.getString(secondaryTableKey, defaultValue);
  }

  static String resolveHiveConfDir() {
    if (!isDevProfile()) {
      return null;
    }
    URL hiveSiteResource =
        LauncherConfigurationLoader.class.getClassLoader().getResource(DEV_HIVE_SITE_RESOURCE);
    if (hiveSiteResource == null) {
      throw new IllegalStateException(
          "Hive catalog requires classpath resource in dev profile: " + DEV_HIVE_SITE_RESOURCE);
    }
    if (!"file".equalsIgnoreCase(hiveSiteResource.getProtocol())) {
      throw new IllegalStateException(
          "Hive catalog dev resource must be a file resource: " + DEV_HIVE_SITE_RESOURCE);
    }
    try {
      return new java.io.File(hiveSiteResource.toURI()).getParentFile().getAbsolutePath();
    } catch (Exception e) {
      throw new IllegalStateException(
          "Failed to resolve Hive conf dir from resource: " + DEV_HIVE_SITE_RESOURCE, e);
    }
  }

  private static String unzipSafely(String value) {
    return value;
  }

  private static Map<String, String> readYamlConfig(InputStream inputStream) {
    Objects.requireNonNull(inputStream, "config input stream must not be null");
    LoadSettings settings = LoadSettings.builder().build();
    Object loaded = new Load(settings).loadFromInputStream(inputStream);
    if (loaded == null) {
      return Collections.emptyMap();
    }
    if (!(loaded instanceof Map)) {
      throw new IllegalArgumentException("Yaml config root must be a map");
    }
    Map<String, String> parsed = new LinkedHashMap<>();
    flattenYamlMap(parsed, "", (Map<?, ?>) loaded);
    return parsed;
  }

  private static void flattenYamlMap(Map<String, String> flattened, String prefix, Map<?, ?> map) {
    for (Map.Entry<?, ?> entry : map.entrySet()) {
      if (entry.getKey() == null || entry.getValue() == null) {
        continue;
      }
      String key =
          prefix.isEmpty() ? String.valueOf(entry.getKey()) : prefix + "." + entry.getKey();
      Object value = entry.getValue();
      if (value instanceof Map) {
        flattenYamlMap(flattened, key, (Map<?, ?>) value);
      } else {
        flattened.put(key, String.valueOf(value));
      }
    }
  }
}
