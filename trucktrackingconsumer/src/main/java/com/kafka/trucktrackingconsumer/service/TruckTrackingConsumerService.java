package com.kafka.trucktrackingconsumer.service;

import com.kafka.trucktrackingconsumer.model.TruckCoordinates;
import com.kafka.trucktrackingconsumer.serializer.TruckCoordinateDeserializer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

@Service
public class TruckTrackingConsumerService {
    @Value("${bootstrap.servers}")
    private String bootstrapServers;

    @Value("${group.id}")
    private String groupId;

    public void consumeMessage(){
        Properties properties = new Properties();
        properties.put("bootstrap.servers", bootstrapServers);
        properties.put("key.deserializer", IntegerDeserializer.class.getName());
        properties.put("value.deserializer", TruckCoordinateDeserializer.class.getName());
        properties.put("group.id", groupId);

        KafkaConsumer<Integer, TruckCoordinates> consumer = new KafkaConsumer<>(properties);
        consumer.subscribe(Collections.singletonList("TruckTrackingTopic"));
        ConsumerRecords<Integer, TruckCoordinates> records = consumer.poll(Duration.ofSeconds(20));
        for(var record : records) {
            TruckCoordinates truckCoordinates = record.value();
            System.out.println("Received message: " + truckCoordinates.getId() + " - " +
                    "Latitude: " + truckCoordinates.getLatitude() + ", " +
                    "Longitude: " + truckCoordinates.getLongitude());
        }
        consumer.close();
    }
}
