package com.kafka.trucktracking.serializers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.trucktracking.model.TruckCoordinates;
import org.apache.kafka.common.serialization.Serializer;

public class TruckCoordinateSerializer implements Serializer<TruckCoordinates> {
    @Override
    public byte[] serialize(String topic, TruckCoordinates truckCoordinates) {
        byte[] response = null;
        ObjectMapper mapper = new ObjectMapper();
        try {
            response = mapper.writeValueAsString(truckCoordinates).getBytes();
        }  catch (JsonProcessingException e) {
            e.printStackTrace();
        }
        return response;
    }
}
