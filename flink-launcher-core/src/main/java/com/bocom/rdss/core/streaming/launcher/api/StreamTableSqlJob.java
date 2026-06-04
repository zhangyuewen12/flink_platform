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

import com.bocom.rdss.core.streaming.launcher.context.DataStreamEnvConfigFunction;
import com.bocom.rdss.core.streaming.launcher.context.TableSqlEnvConfigFunction;
import com.bocom.rdss.core.streaming.launcher.runtime.StreamTableSqlJobRuntime;

public interface StreamTableSqlJob extends StreamParkJob {

  @Override
  default JobType jobType() {
    return JobType.STREAM_TABLE;
  }

  /** 配置 DataStream 侧的运行环境。 */
  default DataStreamEnvConfigFunction configStream() {
    return (env, parameterTool) -> {};
  }

  /** 配置 Table 侧的运行环境。 */
  default TableSqlEnvConfigFunction configTable() {
    return (tableConfig, parameterTool) -> {};
  }

  /** 两套上下文都创建完成后执行。 */
  default void init(StreamTableSqlJobRuntime runtime) throws Exception {}

  /** 业务主逻辑，适合流表混合场景。 */
  void handle(StreamTableSqlJobRuntime runtime) throws Exception;

  /** 作业结束前的收尾钩子。 */
  default void destroy(StreamTableSqlJobRuntime runtime) throws Exception {}
}
