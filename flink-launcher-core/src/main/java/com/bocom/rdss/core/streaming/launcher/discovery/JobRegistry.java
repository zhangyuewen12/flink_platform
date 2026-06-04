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

import com.bocom.rdss.core.streaming.launcher.api.DataStreamJob;
import com.bocom.rdss.core.streaming.launcher.api.StreamParkJob;
import com.bocom.rdss.core.streaming.launcher.api.StreamTableSqlJob;
import com.bocom.rdss.core.streaming.launcher.api.TableSqlJob;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class JobRegistry {

  /**
   * 注册表现在主要用于测试或手动注入场景。
   *
   * <p>默认启动路径会直接走 {@link JobDiscovery}，不需要业务侧手工维护注册表。
   */
  private final List<StreamParkJob> jobs = new ArrayList<>();

  public JobRegistry registerStreaming(DataStreamJob job) {
    return register(job);
  }

  public JobRegistry registerTable(TableSqlJob job) {
    return register(job);
  }

  public JobRegistry registerStreamTable(StreamTableSqlJob job) {
    return register(job);
  }

  /**
   * 根据作业实现类返回的 flinkJobName 做匹配。
   *
   * <p>如果没有匹配到，或者有多个实现类返回了同一个名字，都直接失败。
   */
  public StreamParkJob getRequired(String jobName) {
    StreamParkJob matchedJob = null;
    for (StreamParkJob currentJob : jobs) {
      if (jobName.equals(currentJob.flinkJobName())) {
        if (matchedJob != null) {
          throw new IllegalArgumentException("Duplicate flink jobName: " + jobName);
        }
        matchedJob = currentJob;
      }
    }
    if (matchedJob == null) {
      throw new IllegalArgumentException(
          "Unknown jobName: " + jobName + ", supported jobs: " + jobNames());
    }
    return matchedJob;
  }

  public boolean isEmpty() {
    return jobs.isEmpty();
  }

  public List<String> jobNames() {
    List<String> names = new ArrayList<>();
    for (StreamParkJob job : jobs) {
      names.add(job.flinkJobName());
    }
    return Collections.unmodifiableList(names);
  }

  public JobRegistry register(StreamParkJob job) {
    if (job == null) {
      throw new IllegalArgumentException("Job must not be null");
    }
    jobs.add(job);
    return this;
  }
}
