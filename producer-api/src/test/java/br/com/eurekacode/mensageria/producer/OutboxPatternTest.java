package br.com.eurekacode.mensageria.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.domain.CompraRepository;
import br.com.eurekacode.mensageria.domain.CompraStatus;
import br.com.eurekacode.mensageria.domain.OutboxRepository;
import br.com.eurekacode.mensageria.domain.OutboxStatus;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * POST → mesma TX grava compra RECEBIDA + outbox PENDING → scheduler → SENT + msg na fila.
 */
@SpringBootTest(properties = {
        "compra.outbox.poll-interval-ms=150"
})
@AutoConfigureMockMvc
@Testcontainers(disabledWithoutDocker = true)
class OutboxPatternTest {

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
    private CompraRepository compraRepository;

    @Autowired
    private OutboxRepository outboxRepository;

    @Autowired
    private RabbitAdmin rabbitAdmin;

    @Test
    void postGravaOutboxEPublisherEnviaAoRabbit() throws Exception {
        String key = "it-outbox-" + UUID.randomUUID();
        String body = """
                {
                  "idempotencyKey": "%s",
                  "produtoId": "SKU-OUTBOX",
                  "quantidade": 1,
                  "clienteId": "cli-outbox"
                }
                """.formatted(key);

        mockMvc.perform(post("/compras")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header(AmqpConstants.CORRELATION_HEADER, "corr-outbox")
                        .content(body))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("accepted"));

        assertThat(compraRepository.findByIdempotencyKey(key))
                .isPresent()
                .get()
                .satisfies(c -> {
                    assertThat(c.getStatus()).isEqualTo(CompraStatus.RECEBIDA);
                    assertThat(c.getCorrelationId()).isEqualTo("corr-outbox");
                });

        assertThat(outboxRepository.findByIdempotencyKey(key))
                .isPresent()
                .get()
                .satisfies(o -> {
                    assertThat(o.getStatus()).isIn(OutboxStatus.PENDING, OutboxStatus.SENT);
                    assertThat(o.getExchange()).isEqualTo("compra.exchange");
                    assertThat(o.getRoutingKey()).isEqualTo("compra.criada");
                    assertThat(o.getPayload()).contains("SKU-OUTBOX");
                });

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(outboxRepository.findByIdempotencyKey(key))
                    .isPresent()
                    .get()
                    .extracting(o -> o.getStatus())
                    .isEqualTo(OutboxStatus.SENT);
            assertThat(outboxRepository.findByIdempotencyKey(key).orElseThrow().getSentAt()).isNotNull();
            assertThat(rabbitAdmin.getQueueInfo("compra.queue").getMessageCount()).isGreaterThanOrEqualTo(1);
        });
    }
}
