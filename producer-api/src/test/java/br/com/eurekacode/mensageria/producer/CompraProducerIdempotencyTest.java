package br.com.eurekacode.mensageria.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.domain.CompraRepository;
import br.com.eurekacode.mensageria.domain.CompraStatus;
import br.com.eurekacode.mensageria.domain.OutboxRepository;
import br.com.eurekacode.mensageria.domain.OutboxStatus;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;
import org.testcontainers.utility.DockerImageName;

@SpringBootTest(properties = {
        "compra.outbox.poll-interval-ms=200"
})
@AutoConfigureMockMvc
@Testcontainers(disabledWithoutDocker = true)
class CompraProducerIdempotencyTest {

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
    private StringRedisTemplate redisTemplate;

    @Autowired
    private RabbitAdmin rabbitAdmin;

    @Autowired
    private CompraRepository compraRepository;

    @Autowired
    private OutboxRepository outboxRepository;

    @Test
    void publicaUmaVezEReenvioRetornaAlreadyProcessed() throws Exception {
        String body = """
                {
                  "idempotencyKey": "it-producer-1",
                  "produtoId": "SKU-1",
                  "quantidade": 2,
                  "clienteId": "cli-it"
                }
                """;

        mockMvc.perform(post("/compras")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header(AmqpConstants.CORRELATION_HEADER, "corr-it-producer")
                        .content(body))
                .andExpect(status().isAccepted())
                .andExpect(header().string(AmqpConstants.CORRELATION_HEADER, "corr-it-producer"))
                .andExpect(jsonPath("$.status").value("accepted"));

        mockMvc.perform(post("/compras")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header(AmqpConstants.CORRELATION_HEADER, "corr-it-producer-2")
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("already_processed"));

        assertThat(redisTemplate.hasKey(AmqpConstants.REDIS_PRODUCER_PREFIX + "it-producer-1")).isTrue();
        assertThat(compraRepository.findByIdempotencyKey("it-producer-1"))
                .isPresent()
                .get()
                .extracting(c -> c.getStatus())
                .isEqualTo(CompraStatus.RECEBIDA);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(outboxRepository.findByIdempotencyKey("it-producer-1"))
                    .isPresent()
                    .get()
                    .extracting(o -> o.getStatus())
                    .isEqualTo(OutboxStatus.SENT);
            assertThat(rabbitAdmin.getQueueInfo("compra.queue").getMessageCount()).isEqualTo(1);
        });
    }
}
