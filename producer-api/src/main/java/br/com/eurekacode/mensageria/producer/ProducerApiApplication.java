package br.com.eurekacode.mensageria.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(scanBasePackages = "br.com.eurekacode.mensageria")
@EntityScan(basePackages = "br.com.eurekacode.mensageria.domain")
@EnableJpaRepositories(basePackages = "br.com.eurekacode.mensageria.domain")
@EnableScheduling
public class ProducerApiApplication {

    public static void main(String[] args) {
        SpringApplication.run(ProducerApiApplication.class, args);
    }
}
