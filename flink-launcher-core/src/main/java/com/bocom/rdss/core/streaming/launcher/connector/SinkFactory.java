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

import org.apache.flink.api.connector.sink2.Sink;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class SinkFactory {

  private final Map<String, ConnectorConfig> configs;
  private final Map<String, SinkProvider> providers;

  public SinkFactory(Map<String, String> connectorConfiguration) {
    this.configs =
        Collections.unmodifiableMap(ConnectorConfigurations.sinks(connectorConfiguration));
    this.providers = defaultProviders();
  }

  public <T> Sink<T> get(String sinkId, Class<T> dataType) {
    ConnectorConfig config = configs.get(sinkId);
    if (config == null) {
      throw new IllegalArgumentException(
          "Sink config not found: " + sinkId + ". Available configured sinks: " + configs.keySet());
    }
    if (!config.enabled()) {
      throw new IllegalArgumentException("Sink config is disabled: " + sinkId);
    }

    SinkProvider provider = providers.get(config.type().toLowerCase(Locale.ROOT));
    if (provider == null) {
      throw new IllegalArgumentException(
          "Unsupported sink type for "
              + sinkId
              + ": "
              + config.type()
              + ". Available sink providers: "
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

  public boolean enabled(String sinkId) {
    ConnectorConfig config = configs.get(sinkId);
    return config != null && config.enabled();
  }

  private Map<String, SinkProvider> defaultProviders() {
    Map<String, SinkProvider> registeredProviders = new LinkedHashMap<>();
    register(registeredProviders, new KafkaSinkProvider());
    return registeredProviders;
  }

  private void register(Map<String, SinkProvider> registeredProviders, SinkProvider provider) {
    registeredProviders.put(provider.type().toLowerCase(Locale.ROOT), provider);
  }
}
