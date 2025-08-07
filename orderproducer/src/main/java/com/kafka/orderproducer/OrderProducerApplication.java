package com.kafka.orderproducer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class OrderProducerApplication implements CommandLineRunner {

	@Autowired
	private SimpleProducerService simpleProducerService;

	public static void main(String[] args) {
		SpringApplication.run(OrderProducerApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		simpleProducerService.sendMessage();
	}
}
