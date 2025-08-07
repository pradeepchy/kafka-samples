package com.kafka.trucktrackingconsumer.serializer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.trucktrackingconsumer.model.TruckCoordinates;
import org.apache.kafka.common.serialization.Deserializer;

import java.io.IOException;

public class TruckCoordinateDeserializer implements Deserializer<TruckCoordinates>{
    @Override
    public TruckCoordinates deserialize(String topic, byte[] bytes) {
        TruckCoordinates truckCoordinates = null;
        ObjectMapper mapper = new ObjectMapper();
        try {
            truckCoordinates = mapper.readValue(bytes, TruckCoordinates.class);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        return truckCoordinates;
    }
}
