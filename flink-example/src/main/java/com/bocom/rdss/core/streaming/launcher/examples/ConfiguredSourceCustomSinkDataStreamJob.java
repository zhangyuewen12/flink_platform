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

import com.google.auto.service.AutoService;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;

/** DataStream example job that reads a configured source and writes to a custom sink. */
@AutoService(StreamParkJob.class)
public class ConfiguredSourceCustomSinkDataStreamJob
    extends AbstractManualSourceSinkDataStreamJob {

  public static final List<String> EVENTS = new CopyOnWriteArrayList<>();

  @Override
  public String flinkJobName() {
    return "configuredSourceCustomSink";
  }

  @Override
  public void handle(DataStreamJobRuntime runtime) {
    String prefix = runtime.get("prefix", "configured-source");
    runtime
        .env
        .fromSource(
            source(runtime, "wordInput", String.class), WatermarkStrategy.noWatermarks(), "wordInput")
        .map(value -> prefix + ":" + value.toUpperCase(Locale.ROOT))
        .name("format-configured-source-record")
        .addSink(new ColSink())
        .name("customCollectSink");
  }

  private static final class ColSink extends RichSinkFunction<String>{
    @Override
    public void invoke(String value, Context context) throws Exception {
      super.invoke(value, context);
    }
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
