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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;

import java.util.Set;

public interface SimpleDataStreamJob<IN, OUT> extends DataStreamJob {

  default String sourceId() {
    return null;
  }

  default String sinkId() {
    return null;
  }

  Class<IN> inputType();

  Class<OUT> outputType();

  default WatermarkStrategy<IN> watermarkStrategy() {
    return WatermarkStrategy.noWatermarks();
  }

  /**
   * Builds the business stream from the configured source.
   *
   * <p>The returned stream may be any {@link DataStream} subtype, for example a KeyedStream, as
   * long as its element type is {@code OUT}. The framework attaches the configured sink to this
   * final stream, so {@link #outputType()} must describe the elements emitted by the returned
   * stream.
   */
  DataStream<OUT> transform(DataStream<IN> input, DataStreamJobRuntime runtime) throws Exception;

  @Override
  default void handle(DataStreamJobRuntime runtime) throws Exception {
    String resolvedSourceId =
        resolveConfiguredId(sourceId(), runtime.source().enabledIds(), "source");
    String resolvedSinkId = resolveConfiguredId(sinkId(), runtime.sink().enabledIds(), "sink");
    DataStream<IN> input =
        runtime.env.fromSource(
            runtime.source(resolvedSourceId, inputType()), watermarkStrategy(), resolvedSourceId);
    DataStream<OUT> output = transform(input, runtime);
    output.sinkTo(runtime.sink(resolvedSinkId, outputType())).name(resolvedSinkId);
  }

  default String resolveConfiguredId(String configuredId, Set<String> availableIds, String role) {
    if (configuredId != null && !configuredId.trim().isEmpty()) {
      return configuredId.trim();
    }
    if (availableIds.size() == 1) {
      return availableIds.iterator().next();
    }
    throw new IllegalArgumentException(
        "Unable to infer "
            + role
            + " id. Please override "
            + role
            + "Id() when configured "
            + role
            + " count is "
            + availableIds.size()
            + ". Available "
            + role
            + " ids: "
            + availableIds);
  }
}
