package com.kafka.trucktracking;

import com.kafka.trucktracking.service.TruckTrackingService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class TruckTrackingApplication implements CommandLineRunner {

	@Autowired
	private TruckTrackingService truckTrackingService;

	public static void main(String[] args) {
		SpringApplication.run(TruckTrackingApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		truckTrackingService.sendTrackingData();
	}
}
