package com.ruyuan.event.streaming.utils;
import com.ruyuan.event.streaming.pojo.EventClientLog;
import com.ruyuan.event.streaming.pojo.EventJoinLog;
import com.ruyuan.event.streaming.pojo.EventServerLog;
import com.ruyuan.event.streaming.schema.EventClientLogSchema;
import com.ruyuan.event.streaming.schema.EventJoinLogSchema;
import com.ruyuan.event.streaming.schema.EventServerLogSchema;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;

import java.util.Properties;

/**
 *  FlinkKafkaConsumer,Flink整合kafka的代码
 * */
public class FlinkKafkaUtils {

    public static Properties getProducerProperties(String brokers) {
        Properties properties = getCommonProperties();
        properties.setProperty("bootstrap.servers", brokers);
        properties.setProperty("metadata.broker.list", brokers);
        properties.setProperty("zookeeper.connect", Constants.HOSTNAME+":"+Constants.ZOOKEEPER_PORT);
        return properties;
    }

    public static Properties getConsumerProperties(String brokers,String groupId) {
        Properties properties = getCommonProperties();
        properties.setProperty("group.id",groupId);
        properties.setProperty("bootstrap.servers", brokers);
        properties.setProperty("metadata.broker.list", brokers);
        properties.setProperty("zookeeper.connect", Constants.HOSTNAME+":"+Constants.ZOOKEEPER_PORT);
        return properties;
    }

    public static Properties getCommonProperties() {
        Properties properties = new Properties();
        properties.setProperty("linger.ms", "100");
        properties.setProperty("retries", "100");
        properties.setProperty("retry.backoff.ms", "200");
        properties.setProperty("buffer.memory", "524288");
        properties.setProperty("batch.size", "100");
        properties.setProperty("max.request.size", "524288");
        properties.setProperty("compression.type", "snappy");
        properties.setProperty("request.timeout.ms", "180000");
        properties.setProperty("max.block.ms", "180000");
        return properties;
    }

    public static FlinkKafkaConsumer<EventServerLog> getKafkaEventServerSource(String topic,EventServerLogSchema eventServerLogSchema,String groupId) {
        Properties props = getProducerProperties(Constants.BROKERS);
        props.setProperty("auto.offset.reset", "latest");
        props.setProperty("group.id",topic+groupId);
        //指定Topic
        FlinkKafkaConsumer<EventServerLog> source = new FlinkKafkaConsumer<>(topic, eventServerLogSchema, props);
        return source;
    }

    public static FlinkKafkaConsumer<EventJoinLog> getKafkaEventJoinRetrySource(String topic, EventJoinLogSchema eventJoinLogSchema, String groupId) {
        Properties props = getProducerProperties(Constants.BROKERS);
        props.setProperty("auto.offset.reset", "latest");
        props.setProperty("group.id",topic+groupId);
        //指定Topic
        FlinkKafkaConsumer<EventJoinLog> source = new FlinkKafkaConsumer<>(topic, eventJoinLogSchema, props);
        return source;
    }

    public static FlinkKafkaConsumer<EventClientLog> getKafkaEventClientSource(String topic, EventClientLogSchema eventClientLogSchema, String groupId) {
        Properties props = getProducerProperties(Constants.BROKERS);
        props.setProperty("auto.offset.reset", "latest");
        props.setProperty("group.id",topic+groupId);
        //指定Topic
        FlinkKafkaConsumer<EventClientLog> source = new FlinkKafkaConsumer<>(topic, eventClientLogSchema, props);
        return source;
    }
}
