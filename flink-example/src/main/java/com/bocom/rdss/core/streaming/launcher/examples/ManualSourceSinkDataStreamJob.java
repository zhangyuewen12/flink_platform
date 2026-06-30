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
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;

/** DataStream example job whose source and sink are both created by business code. */
@AutoService(StreamParkJob.class)
public class ManualSourceSinkDataStreamJob extends AbstractManualSourceSinkDataStreamJob {

  public static final List<String> EVENTS = new CopyOnWriteArrayList<>();

  @Override
  public String flinkJobName() {
    return "manualSourceSink";
  }

  @Override
  public void init(DataStreamJobRuntime runtime) {
    EVENTS.add("init:" + runtime.jobName());
  }

  private Source<Long, ?, ?> manualNumberSource() {
    return new NumberSequenceSource(1L, 2L);
  }

  private Sink<String> collectSink() {
    return new CollectSink();
  }

  @Override
  public void handle(DataStreamJobRuntime runtime) {
    String prefix = runtime.get("prefix", "manual");
    runtime
        .env
        .fromSource(manualNumberSource(), WatermarkStrategy.noWatermarks(), "manualNumberSource")
        .map(value -> prefix + ":" + ("manual-source-" + value).toUpperCase(Locale.ROOT))
        .sinkTo(collectSink())
        .name("manualCollectSink");
  }

  @Override
  public void destroy(DataStreamJobRuntime runtime) {
    EVENTS.add("destroy:" + runtime.jobName());
  }

  private static final class CollectSink implements Sink<String> {

    @Override
    public SinkWriter<String> createWriter(InitContext context) {
      return new CollectSinkWriter();
    }
  }

  private static final class CollectSinkWriter implements SinkWriter<String> {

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
