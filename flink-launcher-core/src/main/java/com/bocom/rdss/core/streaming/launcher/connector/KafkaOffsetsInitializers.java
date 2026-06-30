package com.bocom.rdss.core.streaming.launcher.connector;

import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;

import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

final class KafkaOffsetsInitializers {

  private KafkaOffsetsInitializers() {}

  static OffsetsInitializer latest() {
    return new ReaderSideOffsetsInitializer(KafkaPartitionSplit.LATEST_OFFSET, "LATEST");
  }

  static OffsetsInitializer earliest() {
    return new ReaderSideOffsetsInitializer(KafkaPartitionSplit.EARLIEST_OFFSET, "EARLIEST");
  }

  static OffsetsInitializer committedOffsets() {
    return new ReaderSideOffsetsInitializer(KafkaPartitionSplit.COMMITTED_OFFSET, "NONE");
  }

  private static final class ReaderSideOffsetsInitializer implements OffsetsInitializer {

    private static final long serialVersionUID = 1L;

    private final long startingOffset;
    private final String offsetResetStrategy;

    private ReaderSideOffsetsInitializer(long startingOffset, String offsetResetStrategy) {
      this.startingOffset = startingOffset;
      this.offsetResetStrategy = offsetResetStrategy;
    }

    @Override
    public Map<TopicPartition, Long> getPartitionOffsets(
        Collection<TopicPartition> partitions, PartitionOffsetsRetriever partitionOffsetsRetriever) {
      Map<TopicPartition, Long> initialOffsets = new HashMap<>();
      for (TopicPartition partition : partitions) {
        initialOffsets.put(partition, startingOffset);
      }
      return initialOffsets;
    }

    @Override
    public OffsetResetStrategy getAutoOffsetResetStrategy() {
      return OffsetResetStrategy.valueOf(offsetResetStrategy);
    }

    @SuppressWarnings("unused")
    public void validate(Properties properties) {
      if (startingOffset == KafkaPartitionSplit.COMMITTED_OFFSET
          && !properties.containsKey("group.id")) {
        throw new IllegalStateException(
            "Property group.id is required when using committed offset for offsets initializer");
      }
    }
  }
}
