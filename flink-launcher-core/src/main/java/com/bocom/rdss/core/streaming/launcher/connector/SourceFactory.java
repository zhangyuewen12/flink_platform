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

import org.apache.flink.api.connector.source.Source;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class SourceFactory {

  private final Map<String, ConnectorConfig> configs;
  private final Map<String, SourceProvider> providers;

  public SourceFactory(Map<String, String> connectorConfiguration) {
    this.configs =
        Collections.unmodifiableMap(ConnectorConfigurations.sources(connectorConfiguration));
    this.providers = defaultProviders();
  }

  public <T> Source<T, ?, ?> get(String sourceId, Class<T> dataType) {
    ConnectorConfig config = configs.get(sourceId);
    if (config == null) {
      throw new IllegalArgumentException(
          "Source config not found: "
              + sourceId
              + ". Available configured sources: "
              + configs.keySet());
    }
    if (!config.enabled()) {
      throw new IllegalArgumentException("Source config is disabled: " + sourceId);
    }

    SourceProvider provider = providers.get(config.type().toLowerCase(Locale.ROOT));
    if (provider == null) {
      throw new IllegalArgumentException(
          "Unsupported source type for "
              + sourceId
              + ": "
              + config.type()
              + ". Available source providers: "
              + providers.keySet());
    }
    return provider.create(config, dataType);
  }

  public Set<String> ids() {
    return configs.keySet();
  }

  public Set<String> enabledIds() {
    Set<String> enabledIds = new LinkedHashSet<>();
    for (ConnectorConfig config : configs.values()) {
      if (config.enabled()) {
        enabledIds.add(config.id());
      }
    }
    return enabledIds;
  }

  public boolean enabled(String sourceId) {
    ConnectorConfig config = configs.get(sourceId);
    return config != null && config.enabled();
  }

  private Map<String, SourceProvider> defaultProviders() {
    Map<String, SourceProvider> registeredProviders = new LinkedHashMap<>();
    register(registeredProviders, new KafkaSourceProvider());
    return registeredProviders;
  }

  private void register(Map<String, SourceProvider> registeredProviders, SourceProvider provider) {
    registeredProviders.put(provider.type().toLowerCase(Locale.ROOT), provider);
  }
}
