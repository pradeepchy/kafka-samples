package com.kafka.orderproducer;

import com.kafka.avro.Order;
import com.kafka.partitioner.CustomOrderPartitioner;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Properties;

@Component
public class SimpleProducerService {
    @Value("${bootstrap.servers}")
    private String bootstrapServers;

    public void sendMessage(){

        Properties properties = new Properties();
        properties.put("bootstrap.servers", bootstrapServers);
        properties.put("key.serializer", KafkaAvroSerializer.class.getName());
        properties.put("value.serializer", KafkaAvroSerializer.class.getName());
        properties.put("schema.registry.url", "http://localhost:8081");
        properties.put("partitioner.class", CustomOrderPartitioner.class.getName());

        Producer<String, Order> producer = new KafkaProducer<>(properties);
        Order order = new Order("Pradeep", "Mac Book Pro", 10);
        ProducerRecord<String, Order> record = new ProducerRecord<>(
                "OrderTopic",
                order.getCustomerName().toString(),
                order
        );
        try{
            producer.send(record, new OrderCallback());
            producer.flush();
        }catch (Exception ex){
            System.out.println("Error while sending message: " + ex.getMessage());
        } finally {
            producer.close();
        }
    }
}
