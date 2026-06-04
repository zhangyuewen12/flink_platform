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

import com.bocom.rdss.core.streaming.launcher.api.StreamParkJob;

import java.util.ArrayList;
import java.util.List;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;

/**
 * 启动阶段只读取 SPI 文件里登记过的作业实现类，然后根据 {@link StreamParkJob#flinkJobName()} 匹配目标作业。
 *
 * <p>这样不会遍历整个 classpath，只会处理通过 {@code @AutoService(StreamParkJob.class)} 显式注册过的作业类。
 */
public final class JobDiscovery {

  private JobDiscovery() {}

  public static StreamParkJob discoverRequired(String jobName) {
    ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
    if (classLoader == null) {
      classLoader = JobDiscovery.class.getClassLoader();
    }

    List<String> discoveredJobNames = new ArrayList<>();
    StreamParkJob matchedJob = null;
    try {
      ServiceLoader<StreamParkJob> loader = ServiceLoader.load(StreamParkJob.class, classLoader);
      for (StreamParkJob currentJob : loader) {
        String currentJobName = currentJob.flinkJobName();
        discoveredJobNames.add(currentJobName);
        if (jobName.equals(currentJobName)) {
          if (matchedJob != null) {
            throw new IllegalArgumentException("Duplicate flink jobName: " + jobName);
          }
          matchedJob = currentJob;
        }
      }
    } catch (ServiceConfigurationError e) {
      throw new IllegalStateException("Failed to load StreamPark jobs via SPI", e);
    }

    if (matchedJob == null) {
      throw new IllegalArgumentException(
          "Unknown jobName: " + jobName + ", supported jobs: " + discoveredJobNames);
    }
    return matchedJob;
  }
}
