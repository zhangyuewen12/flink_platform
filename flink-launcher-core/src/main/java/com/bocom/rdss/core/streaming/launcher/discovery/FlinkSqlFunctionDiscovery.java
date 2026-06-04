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

package com.bocom.rdss.core.streaming.launcher.discovery;

import com.bocom.rdss.core.streaming.launcher.api.FlinkSqlFunction;

import org.apache.flink.table.api.TableEnvironment;

import java.util.HashSet;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;

/** Discovers Flink SQL functions via SPI and registers them before SQL execution. */
public final class FlinkSqlFunctionDiscovery {

  private FlinkSqlFunctionDiscovery() {}

  public static int registerFunctions(TableEnvironment tableEnvironment) {
    if (tableEnvironment == null) {
      throw new IllegalArgumentException("tableEnvironment must not be null");
    }

    int registeredCount = 0;
    Set<String> registeredNames = new HashSet<>();
    try {
      ServiceLoader<FlinkSqlFunction> loader =
          ServiceLoader.load(FlinkSqlFunction.class, contextClassLoader());
      for (FlinkSqlFunction function : loader) {
        String functionName = normalizeFunctionName(function.functionName());
        if (!registeredNames.add(functionName)) {
          throw new IllegalArgumentException("Duplicate Flink SQL function name: " + functionName);
        }
        tableEnvironment.createTemporarySystemFunction(functionName, function.functionClass());
        registeredCount++;
      }
    } catch (ServiceConfigurationError e) {
      throw new IllegalStateException("Failed to load Flink SQL functions via SPI", e);
    }
    return registeredCount;
  }

  private static String normalizeFunctionName(String functionName) {
    if (functionName == null || functionName.trim().isEmpty()) {
      throw new IllegalArgumentException("Flink SQL function name must not be blank");
    }
    return functionName.trim();
  }

  private static ClassLoader contextClassLoader() {
    ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
    if (classLoader == null) {
      classLoader = FlinkSqlFunctionDiscovery.class.getClassLoader();
    }
    return classLoader;
  }
}
