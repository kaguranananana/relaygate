package io.relaygate.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;

@SpringBootApplication(exclude = {KafkaAutoConfiguration.class})
public class RelayGateApplication {

    public static void main(String[] args) {
        SpringApplication.run(RelayGateApplication.class, args);
    }
}
