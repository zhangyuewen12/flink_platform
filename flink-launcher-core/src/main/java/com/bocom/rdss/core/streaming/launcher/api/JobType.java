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

package com.bocom.rdss.core.streaming.launcher.api;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.stream.Collectors;

public enum JobType {
  DATA_STREAM("flinkstreaming", "datastream", "streaming"),
  SQL("flinksql", "sql", "table"),
  STREAM_TABLE("flinkstreamtable", "streamtable", "streamtablesql");

  private static final Set<String> SUPPORTED_VALUES =
      Collections.unmodifiableSet(collectSupportedValues());

  private final String value;
  private final Set<String> aliases;

  JobType(String value, String... aliases) {
    this.value = value;
    Set<String> normalizedValues = new LinkedHashSet<>();
    normalizedValues.add(normalize(value));
    for (String alias : aliases) {
      normalizedValues.add(normalize(alias));
    }
    this.aliases = Collections.unmodifiableSet(normalizedValues);
  }

  public String value() {
    return value;
  }

  public static JobType fromValue(String value) {
    String normalized = normalize(value);
    for (JobType jobType : values()) {
      if (jobType.aliases.contains(normalized)) {
        return jobType;
      }
    }
    throw new IllegalArgumentException(
        "Unsupported job.type: " + value + ". Supported values: " + supportedValues());
  }

  public static String supportedValues() {
    return SUPPORTED_VALUES.stream().sorted().collect(Collectors.joining(", "));
  }

  private static Set<String> collectSupportedValues() {
    Set<String> supportedValues = new LinkedHashSet<>();
    for (JobType jobType : values()) {
      supportedValues.addAll(jobType.aliases);
    }
    return supportedValues;
  }

  private static String normalize(String value) {
    return value == null ? "" : value.trim().toLowerCase().replace("-", "").replace("_", "");
  }
}
