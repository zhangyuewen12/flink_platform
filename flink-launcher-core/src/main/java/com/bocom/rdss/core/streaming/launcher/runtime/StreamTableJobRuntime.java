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

import com.bocom.rdss.core.streaming.launcher.connector.SinkFactory;
import com.bocom.rdss.core.streaming.launcher.connector.SourceFactory;
import com.bocom.rdss.core.streaming.launcher.context.DataStreamJobContext;
import com.bocom.rdss.core.streaming.launcher.context.StreamTableJobContext;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.source.Source;

public class StreamTableJobRuntime extends JobRuntime<StreamTableJobContext> {

  public final DataStreamJobContext streamEnv;
  public final StreamTableJobContext tableEnv;

  /** 封装 StreamTableSqlContext，便于业务侧统一访问流表两套上下文。 */
  public StreamTableJobRuntime(StreamTableJobContext context) {
    super(context, context.parameter());
    this.streamEnv = context.streamEnv();
    this.tableEnv = context;
  }

  public SourceFactory source() {
    return streamEnv.source();
  }

  public SinkFactory sink() {
    return streamEnv.sink();
  }

  public <T> Source<T, ?, ?> source(String sourceId, Class<T> dataType) {
    return source().get(sourceId, dataType);
  }

  public <T> Sink<T> sink(String sinkId, Class<T> dataType) {
    return sink().get(sinkId, dataType);
  }
}
