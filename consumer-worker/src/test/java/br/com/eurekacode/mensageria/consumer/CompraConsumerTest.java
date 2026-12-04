package br.com.eurekacode.mensageria.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.domain.CompraRepository;
import br.com.eurekacode.mensageria.domain.CompraStatus;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;
import org.testcontainers.utility.DockerImageName;

@SpringBootTest(properties = {
        "compra.retry.max-retries=1",
        "compra.retry.initial-interval-ms=100",
        "compra.retry.multiplier=1.0",
        "compra.retry.max-interval-ms=100",
        "compra.dlq-ttl=1h"
})
@Testcontainers(disabledWithoutDocker = true)
class CompraConsumerTest {

    @Container
    @ServiceConnection
    static RabbitMQContainer rabbit = new RabbitMQContainer(
            DockerImageName.parse("rabbitmq:3.13-management-alpine")
    );

    @Container
    @ServiceConnection
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer(
            DockerImageName.parse("postgres:16-alpine")
    );

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private RabbitAdmin rabbitAdmin;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private CompraRepository compraRepository;

    @Value("${compra.exchange}")
    private String exchange;

    @Value("${compra.routing-key}")
    private String routingKey;

    @BeforeEach
    void limparFilas() {
        rabbitAdmin.purgeQueue("compra.queue", false);
        rabbitAdmin.purgeQueue("compra.dlq", false);
    }

    @Test
    void processaHappyPathPersisteEGravaIdempotenciaNoRedis() {
        String key = "it-consumer-ok-" + UUID.randomUUID();
        CompraRequest compra = new CompraRequest(key, "SKU-1", 1, "cli-it");

        publicar(compra, "corr-consumer-ok");

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(redisTemplate.hasKey(AmqpConstants.REDIS_CONSUMER_PREFIX + key)).isTrue();
            assertThat(rabbitAdmin.getQueueInfo("compra.queue").getMessageCount()).isZero();
            assertThat(compraRepository.findByIdempotencyKey(key))
                    .isPresent()
                    .get()
                    .satisfies(salva -> {
                        assertThat(salva.getStatus()).isEqualTo(CompraStatus.PROCESSADA);
                        assertThat(salva.getCorrelationId()).isEqualTo("corr-consumer-ok");
                    });
        });
    }

    @Test
    void falhaControladaMarcaFalhadaEDeixaMensagemNaDlq() {
        String key = "it-consumer-fail-" + UUID.randomUUID();
        CompraRequest compra = new CompraRequest(key, AmqpConstants.PRODUTO_FALHA, 1, "cli-it");

        publicar(compra, "corr-consumer-fail");

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(rabbitAdmin.getQueueInfo("compra.queue").getMessageCount()).isZero();
            assertThat(rabbitAdmin.getQueueInfo("compra.dlq").getMessageCount()).isGreaterThanOrEqualTo(1);
            assertThat(compraRepository.findByIdempotencyKey(key))
                    .isPresent()
                    .get()
                    .satisfies(salva -> {
                        assertThat(salva.getStatus()).isEqualTo(CompraStatus.FALHA);
                        assertThat(salva.getCorrelationId()).isEqualTo("corr-consumer-fail");
                    });
        });

        assertThat(redisTemplate.hasKey(AmqpConstants.REDIS_CONSUMER_PREFIX + key)).isFalse();
    }

    private void publicar(CompraRequest compra, String correlationId) {
        rabbitTemplate.convertAndSend(exchange, routingKey, compra, message -> {
            message.getMessageProperties().setCorrelationId(correlationId);
            message.getMessageProperties().setHeader(AmqpConstants.CORRELATION_HEADER, correlationId);
            message.getMessageProperties().setHeader(
                    AmqpConstants.IDEMPOTENCY_HEADER,
                    compra.idempotencyKey()
            );
            return message;
        });
    }
}
