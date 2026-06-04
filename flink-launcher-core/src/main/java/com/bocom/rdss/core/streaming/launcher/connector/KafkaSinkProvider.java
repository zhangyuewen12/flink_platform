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

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaSinkBuilder;

import java.util.Locale;
import java.util.Properties;

final class KafkaSinkProvider implements SinkProvider {

  private static final String KAFKA_TYPE = "kafka";
  private static final String BOOTSTRAP_SERVERS_KEY = "bootstrap.servers";

  @Override
  public String type() {
    return KAFKA_TYPE;
  }

  @Override
  public <T> Sink<T> create(ConnectorConfig config, Class<T> dataType) {
    ensureStringDataType(config, dataType);
    String bootstrapServers = bootstrapServers(config);
    KafkaSinkBuilder<String> builder =
        KafkaSink.<String>builder()
            .setBootstrapServers(bootstrapServers)
            .setKafkaProducerConfig(kafkaProperties(config, bootstrapServers))
            .setRecordSerializer(
                KafkaRecordSerializationSchema.builder()
                    .setTopic(config.require("topic"))
                    .setValueSerializationSchema(new SimpleStringSchema())
                    .build());

    String deliveryGuarantee = config.get("delivery.guarantee", null);
    if (deliveryGuarantee != null && !deliveryGuarantee.trim().isEmpty()) {
      builder.setDeliveryGuarantee(parseDeliveryGuarantee(deliveryGuarantee));
    }

    String transactionalIdPrefix = config.get("transactional.id.prefix", null);
    if (transactionalIdPrefix != null && !transactionalIdPrefix.trim().isEmpty()) {
      builder.setTransactionalIdPrefix(transactionalIdPrefix);
    }
    return cast(builder.build());
  }

  private <T> void ensureStringDataType(ConnectorConfig config, Class<T> dataType) {
    if (!String.class.equals(dataType)) {
      throw new IllegalArgumentException(
          "Kafka sink "
              + config.id()
              + " only supports String data type currently, but requested "
              + dataType.getName());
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

  private DeliveryGuarantee parseDeliveryGuarantee(String deliveryGuarantee) {
    String normalized = deliveryGuarantee.trim().replace('-', '_').toUpperCase(Locale.ROOT);
    return DeliveryGuarantee.valueOf(normalized);
  }

  @SuppressWarnings("unchecked")
  private <T> Sink<T> cast(KafkaSink<String> sink) {
    return (Sink<T>) sink;
  }
}
