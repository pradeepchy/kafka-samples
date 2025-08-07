package com.kafka.orderconsumer;

import com.kafka.avro.Order;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

@Component
public class OrderConsumerService {
    @Value("${bootstrap.servers}")
    private String bootstrapServers;

    @Value("${group.id}")
    private String groupId;

    public void consumeMessage(){
        Properties properties = new Properties();
        properties.put("bootstrap.servers", bootstrapServers);
        properties.put("key.deserializer", KafkaAvroDeserializer.class.getName());
        properties.put("value.deserializer", KafkaAvroDeserializer.class.getName());
        properties.put("group.id", groupId);
        properties.put("schema.registry.url", "http://localhost:8081");
        properties.put("specific.avro.reader", "true");

        KafkaConsumer<String, Order> consumer = new KafkaConsumer<>(properties);
        consumer.subscribe(Collections.singletonList("OrderTopic"));
        try {
            while(true) {
                ConsumerRecords<String, Order> records = consumer.poll(Duration.ofSeconds(20));
                records.forEach(record -> {
                    System.out.println("Received message: " + record.key() + " - " + record.value() +
                            " from partition: " + record.partition() + " at offset: " + record.offset());
                });
            }
        }catch (Exception e) {
            System.out.println("Error while consuming messages: " + e.getMessage());
        } finally {
            consumer.close();
        }
    }
}
