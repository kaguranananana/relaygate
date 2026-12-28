package io.relaygate.control;

import io.relaygate.control.config.ControlProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(ControlProperties.class)
public class RelayGateControlApplication {

    public static void main(String[] args) {
        SpringApplication.run(RelayGateControlApplication.class, args);
    }
}
