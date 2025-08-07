package com.kafka.trucktracking.service;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.RecordMetadata;

public class TruckTrackingCallback implements Callback {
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
