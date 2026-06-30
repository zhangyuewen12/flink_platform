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

import com.bocom.rdss.core.streaming.launcher.runtime.DataStreamJobRuntime;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.source.Source;

import java.util.Set;

/**
 * Base class for DataStream jobs that assemble sources, transformations, and sinks in code.
 *
 * <p>Prefer configured connectors when source/sink can be described by application.yaml. Use native
 * Flink APIs directly in {@link #handle(DataStreamJobRuntime)} for anything that needs custom code.
 */
public abstract class AbstractManualSourceSinkDataStreamJob implements DataStreamJob {

  protected Set<String> sourceIds(DataStreamJobRuntime runtime) {
    return runtime.source().enabledIds();
  }

  protected Set<String> sinkIds(DataStreamJobRuntime runtime) {
    return runtime.sink().enabledIds();
  }

  protected boolean sourceEnabled(DataStreamJobRuntime runtime, String sourceId) {
    return runtime.source().enabled(sourceId);
  }

  protected boolean sinkEnabled(DataStreamJobRuntime runtime, String sinkId) {
    return runtime.sink().enabled(sinkId);
  }

  protected <T> Source<T, ?, ?> source(
      DataStreamJobRuntime runtime, String sourceId, Class<T> dataType) {
    return runtime.source(sourceId, dataType);
  }

  protected <T> Sink<T> sink(DataStreamJobRuntime runtime, String sinkId, Class<T> dataType) {
    return runtime.sink(sinkId, dataType);
  }
}
