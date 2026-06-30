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

import com.bocom.rdss.core.streaming.launcher.api.AbstractStreamTableJob;
import com.bocom.rdss.core.streaming.launcher.api.StreamParkJob;
import com.bocom.rdss.core.streaming.launcher.runtime.StreamTableJobRuntime;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;

import com.google.auto.service.AutoService;

import java.util.Locale;

/** Reads Kafka by configured source, maps records, registers a Table view, and inserts by SQL. */
@AutoService(StreamParkJob.class)
public class KafkaMapToTableInsertStreamTableJob extends AbstractStreamTableJob {

  @Override
  public String flinkJobName() {
    return "kafkaMapToTableInsert";
  }

  @Override
  public void handle(StreamTableJobRuntime runtime) throws Exception {
    String prefix = runtime.get("prefix", "stream-table");
    DataStream<WordRecord> words =
        runtime
            .streamEnv
            .fromSource(
                runtime.source("wordInput", String.class),
                WatermarkStrategy.noWatermarks(),
                "wordInput")
            .map(value -> toWordRecord(prefix, value))
            .returns(WordRecord.class)
            .name("map-word-record");

    runtime.tableEnv.createTemporaryView("word_view", words);
    executeSql(runtime, "001_create_print_sink.sql");
    executeSql(runtime, "002_insert_word.sql");
  }

  private static WordRecord toWordRecord(String prefix, String value) {
    String normalized = value == null ? "" : value.trim().toUpperCase(Locale.ROOT);
    return new WordRecord(prefix + ":" + normalized, normalized.length());
  }

  public static final class WordRecord {

    public String word;
    public int wordLength;

    public WordRecord() {}

    WordRecord(String word, int wordLength) {
      this.word = word;
      this.wordLength = wordLength;
    }
  }
}
