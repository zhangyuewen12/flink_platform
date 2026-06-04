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

import java.util.LinkedHashMap;
import java.util.Map;

final class ConnectorConfigurations {

  private ConnectorConfigurations() {}

  static Map<String, ConnectorConfig> sources(Map<String, String> connectorConfiguration) {
    return parse(connectorConfiguration, "source.");
  }

  static Map<String, ConnectorConfig> sinks(Map<String, String> connectorConfiguration) {
    return parse(connectorConfiguration, "sink.");
  }

  private static Map<String, ConnectorConfig> parse(
      Map<String, String> connectorConfiguration, String prefix) {
    Map<String, Map<String, String>> grouped = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : connectorConfiguration.entrySet()) {
      String key = entry.getKey();
      if (!key.startsWith(prefix) || entry.getValue() == null) {
        continue;
      }

      String rest = key.substring(prefix.length());
      int separatorIndex = rest.indexOf('.');
      if (separatorIndex <= 0 || separatorIndex == rest.length() - 1) {
        continue;
      }

      String id = rest.substring(0, separatorIndex);
      String optionKey = rest.substring(separatorIndex + 1);
      grouped
          .computeIfAbsent(id, ignored -> new LinkedHashMap<>())
          .put(optionKey, entry.getValue());
    }

    Map<String, ConnectorConfig> configs = new LinkedHashMap<>();
    for (Map.Entry<String, Map<String, String>> entry : grouped.entrySet()) {
      configs.put(entry.getKey(), new ConnectorConfig(entry.getKey(), entry.getValue()));
    }
    return configs;
  }
}
