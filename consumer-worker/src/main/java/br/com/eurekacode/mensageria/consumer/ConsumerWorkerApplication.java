package br.com.eurekacode.mensageria.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@SpringBootApplication(scanBasePackages = "br.com.eurekacode.mensageria")
@EntityScan(basePackages = "br.com.eurekacode.mensageria.domain")
@EnableJpaRepositories(basePackages = "br.com.eurekacode.mensageria.domain")
public class ConsumerWorkerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConsumerWorkerApplication.class, args);
    }
}
