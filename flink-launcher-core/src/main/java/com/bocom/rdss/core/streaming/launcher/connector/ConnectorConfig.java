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

package com.bocom.rdss.core.streaming.launcher.connector;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

/** Describes one configured source or sink. */
public final class ConnectorConfig {

  private static final String TYPE_KEY = "type";
  private static final String ENABLED_KEY = "enabled";

  private final String id;
  private final String type;
  private final Map<String, String> options;

  ConnectorConfig(String id, Map<String, String> options) {
    this.id = Objects.requireNonNull(id, "id must not be null");
    this.options = Collections.unmodifiableMap(new LinkedHashMap<>(options));
    this.type = require(TYPE_KEY);
  }

  public String id() {
    return id;
  }

  public String type() {
    return type;
  }

  public boolean enabled() {
    return Boolean.parseBoolean(get(ENABLED_KEY, "true"));
  }

  public Map<String, String> options() {
    return options;
  }

  public String get(String key, String defaultValue) {
    return options.getOrDefault(key, defaultValue);
  }

  public String require(String key) {
    String value = options.get(key);
    if (value == null || value.trim().isEmpty()) {
      throw new IllegalArgumentException("Missing connector config: " + id + "." + key);
    }
    return value;
  }

  public Properties properties(String prefix) {
    Properties properties = new Properties();
    String propertyPrefix = prefix + ".";
    for (Map.Entry<String, String> entry : options.entrySet()) {
      if (entry.getKey().startsWith(propertyPrefix) && entry.getValue() != null) {
        properties.setProperty(entry.getKey().substring(propertyPrefix.length()), entry.getValue());
      }
    }
    return properties;
  }
}
