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

package com.bocom.rdss.core.streaming.launcher.connector;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Kafka record payload with metadata exposed to DataStream jobs. */
public final class KafkaRecordMessage implements Serializable {

  private static final long serialVersionUID = 1L;

  private final String topic;
  private final int partition;
  private final long offset;
  private final long timestamp;
  private final String key;
  private final String value;
  private final Map<String, String> headers;

  KafkaRecordMessage(
      String topic,
      int partition,
      long offset,
      long timestamp,
      String key,
      String value,
      Map<String, String> headers) {
    this.topic = topic;
    this.partition = partition;
    this.offset = offset;
    this.timestamp = timestamp;
    this.key = key;
    this.value = value;
    this.headers = Collections.unmodifiableMap(new LinkedHashMap<>(headers));
  }

  public String topic() {
    return topic;
  }

  public int partition() {
    return partition;
  }

  public long offset() {
    return offset;
  }

  public long timestamp() {
    return timestamp;
  }

  public String key() {
    return key;
  }

  public String value() {
    return value;
  }

  public Map<String, String> headers() {
    return headers;
  }

  @Override
  public String toString() {
    return "KafkaRecordMessage{"
        + "topic='"
        + topic
        + '\''
        + ", partition="
        + partition
        + ", offset="
        + offset
        + ", timestamp="
        + timestamp
        + ", key='"
        + key
        + '\''
        + ", value='"
        + value
        + '\''
        + ", headers="
        + headers
        + '}';
  }
}
