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

package com.bocom.rdss.core.streaming.launcher.runtime;

import com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain;
import com.bocom.rdss.core.streaming.launcher.sql.JobSqlLoader;

import org.apache.flink.api.java.utils.ParameterTool;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

public abstract class JobRuntime<C> {

  private final C context;
  private final ParameterTool parameter;

  protected JobRuntime(C context, ParameterTool parameter) {
    this.context = Objects.requireNonNull(context, "context must not be null");
    this.parameter = Objects.requireNonNull(parameter, "parameter must not be null");
  }

  /** 返回当前作业对应的 StreamPark Context。 */
  public C context() {
    return context;
  }

  /** 返回统一解析后的启动参数。 */
  public ParameterTool parameter() {
    return parameter;
  }

  /** 返回命令行传入的 --jobName。 */
  public String jobName() {
    return parameter.get(UnifiedJobMain.JOB_NAME_OPTION);
  }

  /** 读取可选参数。 */
  public String get(String key) {
    return parameter.get(key);
  }

  /** 读取可选参数，不存在时返回默认值。 */
  public String get(String key, String defaultValue) {
    return parameter.get(key, defaultValue);
  }

  /** 读取必填参数，不存在时立即失败。 */
  public String require(String key) {
    String value = parameter.get(key);
    if (value == null || value.trim().isEmpty()) {
      throw new IllegalArgumentException("Missing required argument: " + key);
    }
    return value;
  }

  /** 判断参数是否存在。 */
  public boolean has(String key) {
    return parameter.has(key);
  }

  /** 读取当前作业 stream/{jobName}/sql 下的 SQL 文件内容，不决定执行方式。 */
  public String loadSql(String sqlFile) throws IOException {
    return JobSqlLoader.loadJobSql(this, sqlFile);
  }

  /** 返回当前作业 stream/{jobName}/sql 下发现的 SQL 文件 classpath 路径。 */
  public List<String> discoverSql() {
    return JobSqlLoader.discoverJobSqlResources(this);
  }

  /** 要求当前作业至少存在一个 SQL 文件，并返回发现的 SQL 文件 classpath 路径。 */
  public List<String> requireSql() {
    return JobSqlLoader.requireJobSqlResources(this);
  }
}
