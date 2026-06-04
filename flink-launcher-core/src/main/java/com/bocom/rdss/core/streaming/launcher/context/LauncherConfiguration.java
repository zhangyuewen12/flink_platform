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

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;

import java.util.Map;
import java.util.Objects;

/** 保存 launcher 解析后的运行时参数和 Flink 配置。 */
final class LauncherConfiguration {

  private final ParameterTool runtimeParameters;
  private final Configuration flinkConfiguration;
  private final Configuration tableConfiguration;
  private final Map<String, String> connectorConfiguration;

  LauncherConfiguration(
      ParameterTool runtimeParameters,
      Configuration flinkConfiguration,
      Configuration tableConfiguration,
      Map<String, String> connectorConfiguration) {
    this.runtimeParameters =
        Objects.requireNonNull(runtimeParameters, "runtimeParameters must not be null");
    this.flinkConfiguration =
        Objects.requireNonNull(flinkConfiguration, "flinkConfiguration must not be null");
    this.tableConfiguration =
        Objects.requireNonNull(tableConfiguration, "tableConfiguration must not be null");
    this.connectorConfiguration =
        Objects.requireNonNull(connectorConfiguration, "connectorConfiguration must not be null");
  }

  ParameterTool runtimeParameters() {
    return runtimeParameters;
  }

  Configuration flinkConfiguration() {
    return flinkConfiguration;
  }

  Configuration tableConfiguration() {
    return tableConfiguration;
  }

  Map<String, String> connectorConfiguration() {
    return connectorConfiguration;
  }
}
