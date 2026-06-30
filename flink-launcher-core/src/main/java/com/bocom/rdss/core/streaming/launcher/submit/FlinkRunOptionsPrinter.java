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

package com.bocom.rdss.core.streaming.launcher.submit;

import org.snakeyaml.engine.v2.api.Load;
import org.snakeyaml.engine.v2.api.LoadSettings;

import java.io.InputStream;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Prints Flink CLI -D options from stream/{jobName}/application.yaml.
 *
 * <p>This class intentionally does not depend on Flink classes. It is meant to run before
 * flink run-application so deployment-time resource options inside the job jar can be expanded into
 * the submit command.
 */
public final class FlinkRunOptionsPrinter {

  private static final String JOB_NAME_OPTION = "jobName";
  private static final String FLINK_PROPERTY_PREFIX = "flink.property.";

  private FlinkRunOptionsPrinter() {}

  public static void main(String[] args) {
    String jobName = requireJobName(args);
    Map<String, String> config = loadJobConfig(jobName);
    for (Map.Entry<String, String> entry : flinkProperties(config).entrySet()) {
      System.out.println(toFlinkCliOption(entry.getKey(), entry.getValue()));
    }
  }

  static Map<String, String> flinkProperties(Map<String, String> config) {
    Map<String, String> properties = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : config.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (key.startsWith(FLINK_PROPERTY_PREFIX) && value != null) {
        properties.put(key.substring(FLINK_PROPERTY_PREFIX.length()), value);
      }
    }
    return properties;
  }

  static String toFlinkCliOption(String key, String value) {
    String normalizedKey = requirePlainToken("Flink config key", key);
    String normalizedValue = requirePlainToken("Flink config value for " + normalizedKey, value);
    return "-D" + normalizedKey + "=" + normalizedValue;
  }

  private static String requireJobName(String[] args) {
    String jobName = null;
    for (int i = 0; i < args.length; i++) {
      String arg = args[i];
      if (("--" + JOB_NAME_OPTION).equals(arg)) {
        if (i + 1 >= args.length) {
          throw new IllegalArgumentException("Missing value for --" + JOB_NAME_OPTION);
        }
        jobName = args[++i];
      } else if (arg.startsWith("--" + JOB_NAME_OPTION + "=")) {
        jobName = arg.substring(("--" + JOB_NAME_OPTION + "=").length());
      } else {
        throw new IllegalArgumentException("Unsupported argument: " + arg);
      }
    }
    return requirePlainToken("jobName", jobName);
  }

  private static String requirePlainToken(String label, String value) {
    if (value == null || value.trim().isEmpty()) {
      throw new IllegalArgumentException(label + " must not be blank");
    }
    String normalized = value.trim();
    for (int i = 0; i < normalized.length(); i++) {
      if (Character.isWhitespace(normalized.charAt(i))) {
        throw new IllegalArgumentException(
            label
                + " must not contain whitespace because it is printed as a shell argument: "
                + normalized);
      }
    }
    return normalized;
  }

  private static Map<String, String> loadJobConfig(String jobName) {
    String resourcePath = "stream/" + jobName + "/application.yaml";
    ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
    if (classLoader == null) {
      classLoader = FlinkRunOptionsPrinter.class.getClassLoader();
    }
    try (InputStream inputStream = classLoader.getResourceAsStream(resourcePath)) {
      if (inputStream == null) {
        throw new IllegalArgumentException("Config file not found in classpath: " + resourcePath);
      }
      return readYamlConfig(inputStream);
    } catch (IllegalArgumentException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalArgumentException("Failed to load classpath config: " + resourcePath, e);
    }
  }

  private static Map<String, String> readYamlConfig(InputStream inputStream) {
    Objects.requireNonNull(inputStream, "config input stream must not be null");
    Object loaded = new Load(LoadSettings.builder().build()).loadFromInputStream(inputStream);
    if (loaded == null) {
      return new LinkedHashMap<>();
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
