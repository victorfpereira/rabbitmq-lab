package br.com.eurekacode.mensageria.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.domain.CompraRepository;
import br.com.eurekacode.mensageria.domain.CompraStatus;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.idempotency.IdempotencyStore;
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
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Coloca uma compra válida na DLQ (simulando estacionamento), com status FALHA e
 * key Redis do consumer presente — e verifica que o reprocess limpa Redis,
 * marca REPROCESSANDO e conclui PROCESSADA.
 */
@SpringBootTest(properties = {
        "compra.retry.max-retries=1",
        "compra.retry.initial-interval-ms=50",
        "compra.retry.multiplier=1.0",
        "compra.retry.max-interval-ms=50",
        "compra.dlq-ttl=1h"
})
@AutoConfigureMockMvc
@Testcontainers(disabledWithoutDocker = true)
class DlqReprocessTest {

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
    private MockMvc mockMvc;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private RabbitAdmin rabbitAdmin;

    @Autowired
    private CompraPersistenceService compraPersistenceService;

    @Autowired
    private CompraRepository compraRepository;

    @Autowired
    private IdempotencyStore<Boolean> consumerIdempotencyStore;

    @Value("${compra.dlx}")
    private String dlx;

    @Value("${compra.dlq-routing-key}")
    private String dlqRoutingKey;

    @BeforeEach
    void limpar() {
        rabbitAdmin.purgeQueue("compra.queue", false);
        rabbitAdmin.purgeQueue("compra.dlq", false);
    }

    @Test
    void reprocessaMensagemDaDlqLimpaRedisEPersisteProcessada() throws Exception {
        String key = "it-dlq-reprocess-" + UUID.randomUUID();
        CompraRequest compra = new CompraRequest(key, "SKU-REPROCESS", 2, "cli-reprocess");

        compraPersistenceService.marcarFalhada(compra, "corr-dlq-reprocess");
        consumerIdempotencyStore.putIfAbsent(key, Boolean.TRUE);

        rabbitTemplate.convertAndSend(dlx, dlqRoutingKey, compra, message -> {
            message.getMessageProperties().setCorrelationId("corr-dlq-reprocess");
            message.getMessageProperties().setHeader(AmqpConstants.CORRELATION_HEADER, "corr-dlq-reprocess");
            message.getMessageProperties().setHeader(AmqpConstants.IDEMPOTENCY_HEADER, key);
            return message;
        });

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(rabbitAdmin.getQueueInfo("compra.dlq").getMessageCount()).isGreaterThanOrEqualTo(1)
        );

        mockMvc.perform(post("/admin/dlq/reprocess").param("max", "5"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.reprocessed").value(1))
                .andExpect(jsonPath("$.idempotencyKeys[0]").value(key));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(rabbitAdmin.getQueueInfo("compra.dlq").getMessageCount()).isZero();
            assertThat(rabbitAdmin.getQueueInfo("compra.queue").getMessageCount()).isZero();
            assertThat(compraRepository.findByIdempotencyKey(key))
                    .isPresent()
                    .get()
                    .extracting(c -> c.getStatus())
                    .isEqualTo(CompraStatus.PROCESSADA);
            assertThat(consumerIdempotencyStore.alreadyExists(key)).isTrue();
        });
    }
}
