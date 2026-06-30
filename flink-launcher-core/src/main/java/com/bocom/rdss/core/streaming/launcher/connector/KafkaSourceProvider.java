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

import com.bocom.rdss.core.streaming.launcher.util.PropertiesUtil;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.stream.Collectors;

final class KafkaSourceProvider implements SourceProvider {

  private static final String KAFKA_TYPE = "kafka";
  private static final String BOOTSTRAP_SERVERS_KEY = "bootstrap.servers";
  private static final String DEFAULT_API_TIMEOUT_MS = "default.api.timeout.ms";

  @Override
  public String type() {
    return KAFKA_TYPE;
  }

  @Override
  public <T> Source<T, ?, ?> create(ConnectorConfig config, Class<T> dataType) {
    String bootstrapServers = bootstrapServers(config);
    List<String> topics = sourceTopics(config);
    Properties properties = kafkaProperties(config, bootstrapServers);
    validateSource(config, properties, topics);
    KafkaSourceBuilder<T> builder =
        KafkaSource.<T>builder()
            .setBootstrapServers(bootstrapServers)
            .setProperties(properties)
            .setTopics(topics)
            .setGroupId(config.get("group.id", config.id()))
            .setStartingOffsets(startingOffsets(config))
            .setDeserializer(recordDeserializer(config, dataType));
    return builder.build();
  }

  private OffsetsInitializer startingOffsets(ConnectorConfig config) {
    String mode = config.get("startup.mode", "latest").toLowerCase(Locale.ROOT);
    switch (mode) {
      case "earliest":
        return KafkaOffsetsInitializers.earliest();
      case "committed-offsets":
      case "group-offsets":
        return KafkaOffsetsInitializers.committedOffsets();
      case "timestamp":
        return OffsetsInitializer.timestamp(Long.parseLong(config.require("startup.timestamp")));
      case "latest":
        return KafkaOffsetsInitializers.latest();
      default:
        throw new IllegalArgumentException(
            "Unsupported kafka startup.mode: "
                + mode
                + ". Supported values are latest, earliest, committed-offsets, group-offsets, timestamp.");
    }
  }

  private Properties kafkaProperties(ConnectorConfig config, String bootstrapServers) {
    Properties properties = config.properties("properties");
    properties.setProperty(BOOTSTRAP_SERVERS_KEY, bootstrapServers);
    return properties;
  }

  private String bootstrapServers(ConnectorConfig config) {
    String configured = config.get(BOOTSTRAP_SERVERS_KEY, null);
    if (configured != null && !configured.trim().isEmpty()) {
      return configured.trim();
    }
    return PropertiesUtil.require("kafka.bootstrap.servers");
  }

  private List<String> sourceTopics(ConnectorConfig config) {
    String topics = config.get("topics", null);
    if (topics != null && !topics.trim().isEmpty()) {
      return splitCsv(topics);
    }
    return Arrays.asList(config.require("topic"));
  }

  private void validateSource(ConnectorConfig config, Properties properties, List<String> topics) {
    if (!Boolean.parseBoolean(config.get("preflight.enabled", "true"))) {
      return;
    }

    int timeoutMs = Integer.parseInt(properties.getProperty(DEFAULT_API_TIMEOUT_MS, "10000"));
    DescribeTopicsOptions options = new DescribeTopicsOptions().timeoutMs(timeoutMs);
    try (AdminClient adminClient = AdminClient.create(properties)) {
      adminClient.describeTopics(topics, options).all().get();
    } catch (Exception e) {
      throw new IllegalStateException(
          "Unable to read Kafka metadata for source "
              + config.id()
              + " topics "
              + topics
              + " from bootstrap.servers="
              + properties.getProperty(BOOTSTRAP_SERVERS_KEY)
              + ". Please start Kafka, create the input topics, or set source."
              + config.id()
              + ".preflight.enabled=false to skip this preflight check.",
          e);
    }
  }

  private List<String> splitCsv(String csv) {
    return Arrays.stream(csv.split(","))
        .map(String::trim)
        .filter(value -> !value.isEmpty())
        .collect(Collectors.toList());
  }

  @SuppressWarnings("unchecked")
  private <T> KafkaRecordDeserializationSchema<T> recordDeserializer(
      ConnectorConfig config, Class<T> dataType) {
    if (String.class.equals(dataType)) {
      return (KafkaRecordDeserializationSchema<T>)
          new StringKafkaRecordDeserializationSchema(config.id());
    }
    if (KafkaRecordMessage.class.equals(dataType)) {
      return (KafkaRecordDeserializationSchema<T>) new KafkaRecordMessageDeserializationSchema();
    }
    return new JsonKafkaRecordDeserializationSchema<>(config.id(), dataType);
  }

  static final class StringKafkaRecordDeserializationSchema
      implements KafkaRecordDeserializationSchema<String> {

    private final String sourceId;

    StringKafkaRecordDeserializationSchema(String sourceId) {
      this.sourceId = sourceId;
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<String> out)
        throws IOException {
      byte[] value = record.value();
      if (value == null) {
        throw new IOException(
            "Kafka source "
                + sourceId
                + " received null value at "
                + record.topic()
                + "-"
                + record.partition()
                + "@"
                + record.offset());
      }
      out.collect(new String(value, StandardCharsets.UTF_8));
    }

    @Override
    public TypeInformation<String> getProducedType() {
      return TypeInformation.of(String.class);
    }
  }

  static final class JsonKafkaRecordDeserializationSchema<T>
      implements KafkaRecordDeserializationSchema<T> {

    private final String sourceId;
    private final Class<T> dataType;
    private transient ObjectMapper objectMapper;

    JsonKafkaRecordDeserializationSchema(String sourceId, Class<T> dataType) {
      this.sourceId = sourceId;
      this.dataType = dataType;
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<T> out)
        throws IOException {
      byte[] value = record.value();
      if (value == null) {
        throw new IOException(
            "Kafka source "
                + sourceId
                + " received null JSON value at "
                + record.topic()
                + "-"
                + record.partition()
                + "@"
                + record.offset());
      }
      String json = new String(value, StandardCharsets.UTF_8);
      try {
        out.collect(objectMapper().readValue(json, dataType));
      } catch (IOException e) {
        throw new IOException(
            "Failed to deserialize Kafka source "
                + sourceId
                + " JSON value to "
                + dataType.getName()
                + ": "
                + json,
            e);
      }
    }

    @Override
    public TypeInformation<T> getProducedType() {
      return TypeInformation.of(dataType);
    }

    private ObjectMapper objectMapper() {
      if (objectMapper == null) {
        objectMapper = new ObjectMapper();
      }
      return objectMapper;
    }
  }

  static final class KafkaRecordMessageDeserializationSchema
      implements KafkaRecordDeserializationSchema<KafkaRecordMessage> {

    @Override
    public void deserialize(
        ConsumerRecord<byte[], byte[]> record, Collector<KafkaRecordMessage> out) {
      out.collect(
          new KafkaRecordMessage(
              record.topic(),
              record.partition(),
              record.offset(),
              record.timestamp(),
              bytesToString(record.key()),
              bytesToString(record.value()),
              headers(record)));
    }

    @Override
    public TypeInformation<KafkaRecordMessage> getProducedType() {
      return TypeInformation.of(KafkaRecordMessage.class);
    }

    private String bytesToString(byte[] bytes) {
      return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    private java.util.Map<String, String> headers(ConsumerRecord<byte[], byte[]> record) {
      java.util.Map<String, String> headers = new java.util.LinkedHashMap<>();
      for (Header header : record.headers()) {
        headers.put(header.key(), bytesToString(header.value()));
      }
      return headers;
    }
  }
}
