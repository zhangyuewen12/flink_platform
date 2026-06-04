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

import java.util.Arrays;

/** Java 版 StreamTableSqlContext 的启动配置。 */
public class StreamTableSqlEnvConfig {

  private final String[] args;
  private final DataStreamEnvConfigFunction streamConfig;
  private final TableSqlEnvConfigFunction tableConfig;

  public StreamTableSqlEnvConfig(
      String[] args,
      DataStreamEnvConfigFunction streamConfig,
      TableSqlEnvConfigFunction tableConfig) {
    this.args = args == null ? new String[0] : Arrays.copyOf(args, args.length);
    this.streamConfig = streamConfig;
    this.tableConfig = tableConfig;
  }

  public String[] args() {
    return Arrays.copyOf(args, args.length);
  }

  public DataStreamEnvConfigFunction streamConfig() {
    return streamConfig;
  }

  public TableSqlEnvConfigFunction tableConfig() {
    return tableConfig;
  }
}
