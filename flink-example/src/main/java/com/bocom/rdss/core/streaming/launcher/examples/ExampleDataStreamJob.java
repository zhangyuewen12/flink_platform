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

import com.bocom.rdss.core.streaming.launcher.api.AbstractDataStreamJob;
import com.bocom.rdss.core.streaming.launcher.api.StreamParkJob;
import com.bocom.rdss.core.streaming.launcher.runtime.DataStreamJobRuntime;

import org.apache.flink.streaming.api.functions.sink.SinkFunction;

import com.google.auto.service.AutoService;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;

/** DataStream example job that uses the launcher-provided DataStream context. */
@AutoService(StreamParkJob.class)
public class ExampleDataStreamJob extends AbstractDataStreamJob {

  public static final List<String> EVENTS = new CopyOnWriteArrayList<>();

  @Override
  public String flinkJobName() {
    return "exampleStreaming";
  }

  @Override
  public void init(DataStreamJobRuntime runtime) {
    EVENTS.add("init:" + runtime.jobName());
  }

  @Override
  public void handle(DataStreamJobRuntime runtime) {
    String env = runtime.get("env", "local");
    runtime
        .env
        .fromElements("streampark", "launcher")
        .map(value -> env + ":" + value.toUpperCase(Locale.ROOT))
        .addSink(new CollectSink());
  }

  @Override
  public void destroy(DataStreamJobRuntime runtime) {
    EVENTS.add("destroy:" + runtime.jobName());
  }

  private static final class CollectSink implements SinkFunction<String> {

    @Override
    public void invoke(String value, Context context) {
      EVENTS.add(value);
    }
  }
}
