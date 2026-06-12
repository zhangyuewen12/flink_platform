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

import com.bocom.rdss.core.streaming.launcher.api.AbstractConfiguredSourceSinkDataStreamJob;
import com.bocom.rdss.core.streaming.launcher.api.StreamParkJob;
import com.bocom.rdss.core.streaming.launcher.runtime.DataStreamJobRuntime;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.auto.service.AutoService;

import java.util.Locale;

/** Reads text from Kafka, computes word count, and writes the result back to Kafka. */
@AutoService(StreamParkJob.class)
public class KafkaWordCountDataStreamJob extends AbstractConfiguredSourceSinkDataStreamJob<String, String> {

  private static final Logger LOG = LoggerFactory.getLogger(KafkaWordCountDataStreamJob.class);

  @Override
  public String flinkJobName() {
    return "kafkaWordCount";
  }

  @Override
  public DataStream<String> transform(DataStream<String> input, DataStreamJobRuntime runtime) {
    LOG.info("Building Kafka word count pipeline");
    return input
        .flatMap(KafkaWordCountDataStreamJob::splitWords)
        .name("split-words")
        .keyBy(value -> value.f0)
        .sum(1)
        .map(value -> value.f0 + "," + value.f1)
        .name("format-count");
  }

  private static void splitWords(String line, Collector<Tuple2<String, Integer>> collector) {
    if (line == null) {
      return;
    }
    for (String word : line.toLowerCase(Locale.ROOT).split("\\W+")) {
      if (!word.isEmpty()) {
        collector.collect(Tuple2.of(word, 1));
      }
    }
  }
}
