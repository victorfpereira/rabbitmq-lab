package br.com.eurekacode.mensageria.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.mensageria.dto.CompraRequest;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class CompraPersistenceServiceTest {

    @Mock
    private CompraRepository compraRepository;

    private CompraPersistenceService service;

    @BeforeEach
    void setUp() {
        service = new CompraPersistenceService(compraRepository);
    }

    @Test
    void registrarRecebidaNaoSobrescreveExistente() {
        Compra existente = new Compra();
        existente.setIdempotencyKey("k1");
        existente.setStatus(CompraStatus.PROCESSADA);
        when(compraRepository.findByIdempotencyKey("k1")).thenReturn(Optional.of(existente));

        Compra result = service.registrarRecebida(
                new CompraRequest("k1", "SKU", 1, "cli"), "corr");

        assertThat(result.getStatus()).isEqualTo(CompraStatus.PROCESSADA);
    }

    @Test
    void registrarRecebidaCriaNova() {
        when(compraRepository.findByIdempotencyKey("k2")).thenReturn(Optional.empty());
        when(compraRepository.save(any(Compra.class))).thenAnswer(inv -> inv.getArgument(0));

        Compra result = service.registrarRecebida(
                new CompraRequest("k2", "SKU", 2, "cli"), "corr");

        assertThat(result.getStatus()).isEqualTo(CompraStatus.RECEBIDA);
        assertThat(result.getProdutoId()).isEqualTo("SKU");
        verify(compraRepository).save(any(Compra.class));
    }

    @Test
    void marcarProcessadaFalhadaEReprocessando() {
        when(compraRepository.findByIdempotencyKey("k3")).thenReturn(Optional.empty());
        when(compraRepository.save(any(Compra.class))).thenAnswer(inv -> inv.getArgument(0));

        CompraRequest req = new CompraRequest("k3", "SKU", 1, "cli");
        assertThat(service.marcarProcessada(req, "corr").getStatus()).isEqualTo(CompraStatus.PROCESSADA);
        assertThat(service.marcarFalhada(req, "corr").getStatus()).isEqualTo(CompraStatus.FALHA);
        assertThat(service.marcarReprocessando(req, "corr").getStatus()).isEqualTo(CompraStatus.REPROCESSANDO);

        ArgumentCaptor<Compra> captor = ArgumentCaptor.forClass(Compra.class);
        verify(compraRepository, org.mockito.Mockito.atLeast(3)).save(captor.capture());
    }

    @Test
    void buscarPorIdempotencyKeyDelega() {
        when(compraRepository.findByIdempotencyKey("k4")).thenReturn(Optional.empty());
        assertThat(service.buscarPorIdempotencyKey("k4")).isEmpty();
    }
}
