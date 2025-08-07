package com.kafka.trucktrackingconsumer;

import com.kafka.trucktrackingconsumer.service.TruckTrackingConsumerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class TruckTrackingConsumerApplication implements CommandLineRunner {

	@Autowired
	private TruckTrackingConsumerService truckTrackingConsumerService;

	public static void main(String[] args) {
		SpringApplication.run(TruckTrackingConsumerApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		truckTrackingConsumerService.consumeMessage();
	}
}
