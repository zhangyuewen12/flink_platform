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

import com.bocom.rdss.core.streaming.launcher.runtime.StreamTableJobRuntime;
import com.bocom.rdss.core.streaming.launcher.sql.TableSqlExecutor;

/** Base class for StreamTable jobs that need DataStream and Table API together. */
public abstract class AbstractStreamTableJob extends AbstractStreamTableSqlJob {

  protected String loadSql(StreamTableJobRuntime runtime, String sqlFile) throws Exception {
    return runtime.loadSql(sqlFile);
  }

  protected int executeSql(StreamTableJobRuntime runtime, String sqlFile) throws Exception {
    return TableSqlExecutor.executeJobSql(runtime, sqlFile);
  }

  protected int executeAllSql(StreamTableJobRuntime runtime) throws Exception {
    return TableSqlExecutor.executeDiscoveredSql(runtime);
  }
}
