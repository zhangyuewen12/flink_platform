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

package com.bocom.rdss.core.streaming.launcher.examples;

import com.bocom.rdss.core.streaming.launcher.api.AbstractManualSourceSinkDataStreamJob;
import com.bocom.rdss.core.streaming.launcher.api.StreamParkJob;
import com.bocom.rdss.core.streaming.launcher.runtime.DataStreamJobRuntime;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;

import com.google.auto.service.AutoService;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** DataStream example job that creates custom Source and Sink instances by Java code. */
@AutoService(StreamParkJob.class)
public class CustomConnectorManualDataStreamJob extends AbstractManualSourceSinkDataStreamJob {

  public static final List<String> EVENTS = new CopyOnWriteArrayList<>();

  @Override
  public String flinkJobName() {
    return "customConnector";
  }

  private Source<Long, ?, ?> numberSource() {
    return new NumberSequenceSource(1L, 5L);
  }

  private Sink<String> collectingSink() {
    return new CollectingStringSink();
  }

  @Override
  public void handle(DataStreamJobRuntime runtime) {
    String prefix = runtime.get("prefix", "custom");
    runtime
        .env
        .fromSource(numberSource(), WatermarkStrategy.noWatermarks(), "codeNumberSource")
        .map(number -> prefix + "-order-" + number)
        .sinkTo(collectingSink())
        .name("codeCollectSink");
  }

  private static final class CollectingStringSink implements Sink<String> {

    @Override
    public SinkWriter<String> createWriter(InitContext context) {
      return new CollectingStringSinkWriter();
    }
  }

  private static final class CollectingStringSinkWriter implements SinkWriter<String> {

    @Override
    public void write(String element, Context context) {
      EVENTS.add(element);
    }

    @Override
    public void flush(boolean endOfInput) throws IOException, InterruptedException {}

    @Override
    public void close() throws Exception {}
  }
}
