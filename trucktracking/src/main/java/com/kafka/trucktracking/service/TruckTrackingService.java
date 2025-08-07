package com.kafka.trucktracking.service;

import com.kafka.trucktracking.model.TruckCoordinates;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Properties;

@Service
public class TruckTrackingService {
    @Value("${bootstrap.servers}")
    private String bootstrapServers;

    @Value("${key.serializer}")
    private String keySerializer;

    @Value("${value.serializer}")
    private String valueSerializer;

   public void sendTrackingData() {
       Properties properties = new Properties();
       properties.put("bootstrap.servers", bootstrapServers);
       properties.put("key.serializer", keySerializer);
       properties.put("value.serializer", valueSerializer);

       KafkaProducer<Integer, TruckCoordinates> producer = new KafkaProducer<>(properties);
       TruckCoordinates truckCoordinates = new TruckCoordinates();
       truckCoordinates.setLatitude("28.5016064");
       truckCoordinates.setLongitude("77.5258112");
       truckCoordinates.setId(1);
       ProducerRecord<Integer, TruckCoordinates> record = new ProducerRecord<>("TruckTrackingTopic",
               truckCoordinates.getId(), truckCoordinates);
       try {
           producer.send(record, new TruckTrackingCallback());
       }catch(Exception e) {
           System.err.println("Error while sending message: " + e.getMessage());
           e.printStackTrace();
       }finally {
           producer.close();
       }
   }
}
