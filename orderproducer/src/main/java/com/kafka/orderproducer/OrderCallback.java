package com.kafka.orderproducer;

import org.apache.kafka.clients.producer.RecordMetadata;

public class OrderCallback implements org.apache.kafka.clients.producer.Callback{

    @Override
    public void onCompletion(RecordMetadata metadata, Exception exception) {
        if (exception != null) {
            System.err.println("Error while producing message to topic : " + metadata.topic());
            exception.printStackTrace();
        } else {
            System.out.println(
                    "Message sent successfully to topic: "
                    + metadata.topic()
                    + " partition: " + metadata.partition()
                    + " offset: " + metadata.offset()
            );
        }
    }
}
