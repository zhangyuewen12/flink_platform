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
import com.bocom.rdss.core.streaming.launcher.runtime.DataStreamJobRuntime;

public interface DataStreamJob extends StreamParkJob {

  @Override
  default JobType jobType() {
    return JobType.DATA_STREAM;
  }

  /** 在创建 DataStreamContext 之前执行统一配置。 */
  default DataStreamEnvConfigFunction config() {
    return (env, parameterTool) -> {};
  }

  /** 上下文创建完成后执行，适合做前置检查或准备工作。 */
  default void init(DataStreamJobRuntime runtime) throws Exception {}

  /** 业务主逻辑，通常在这里构建 DataStream 拓扑。 */
  void handle(DataStreamJobRuntime runtime) throws Exception;

  /** 作业结束前的收尾钩子。 */
  default void destroy(DataStreamJobRuntime runtime) throws Exception {}
}
