package br.com.eurekacode.mensageria.producer;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.domain.CompraStatus;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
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

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers(disabledWithoutDocker = true)
class CompraConsultaTest {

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
    private CompraPersistenceService compraPersistenceService;

    @Test
    void getRetornaCompraPersistida() throws Exception {
        CompraRequest request = new CompraRequest("it-consulta-1", "SKU-9", 3, "cli-consulta");
        compraPersistenceService.marcarProcessada(request, "corr-consulta");

        mockMvc.perform(get("/compras/{idempotencyKey}", "it-consulta-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.idempotencyKey").value("it-consulta-1"))
                .andExpect(jsonPath("$.produtoId").value("SKU-9"))
                .andExpect(jsonPath("$.quantidade").value(3))
                .andExpect(jsonPath("$.clienteId").value("cli-consulta"))
                .andExpect(jsonPath("$.status").value(CompraStatus.PROCESSADA.name()))
                .andExpect(jsonPath("$.correlationId").value("corr-consulta"));
    }

    @Test
    void getRetorna404QuandoNaoExiste() throws Exception {
        mockMvc.perform(get("/compras/{idempotencyKey}", "nao-existe"))
                .andExpect(status().isNotFound());
    }
}
