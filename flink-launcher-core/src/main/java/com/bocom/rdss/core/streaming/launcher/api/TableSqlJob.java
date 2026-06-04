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

import com.bocom.rdss.core.streaming.launcher.context.TableSqlEnvConfigFunction;
import com.bocom.rdss.core.streaming.launcher.runtime.TableSqlJobRuntime;

public interface TableSqlJob extends StreamParkJob {

  @Override
  default JobType jobType() {
    return JobType.TABLE;
  }

  /** 在创建 TableSqlContext 之前执行统一配置。 */
  default TableSqlEnvConfigFunction config() {
    return (tableConfig, parameterTool) -> {};
  }

  /** 上下文创建完成后执行，适合注册函数、校验参数等。 */
  default void init(TableSqlJobRuntime runtime) throws Exception {}

  /** 是否启用框架内置的 SQL 目录扫描与顺序执行能力。 */
  default boolean autoExecuteSqlFiles() {
    return true;
  }

  /** 业务主逻辑，通常在这里执行 SQL 或 Table API。 */
  default void handle(TableSqlJobRuntime runtime) throws Exception {}

  /** 作业结束前的收尾钩子。 */
  default void destroy(TableSqlJobRuntime runtime) throws Exception {}
}
