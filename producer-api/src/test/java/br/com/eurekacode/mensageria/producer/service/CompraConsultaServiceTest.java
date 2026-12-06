package br.com.eurekacode.mensageria.producer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

import br.com.eurekacode.mensageria.domain.Compra;
import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.domain.CompraStatus;
import br.com.eurekacode.mensageria.dto.CompraView;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class CompraConsultaServiceTest {

    @Mock
    private CompraPersistenceService compraPersistenceService;

    private CompraConsultaService service;

    @BeforeEach
    void setUp() {
        service = new CompraConsultaService(compraPersistenceService);
    }

    @Test
    void buscarMapeiaParaView() {
        Compra compra = new Compra();
        compra.setIdempotencyKey("k1");
        compra.setProdutoId("SKU");
        compra.setQuantidade(1);
        compra.setClienteId("cli");
        compra.setStatus(CompraStatus.PROCESSADA);
        when(compraPersistenceService.buscarPorIdempotencyKey("k1")).thenReturn(Optional.of(compra));

        Optional<CompraView> view = service.buscarPorIdempotencyKey("k1");
        assertThat(view).isPresent();
        assertThat(view.get().status()).isEqualTo(CompraStatus.PROCESSADA);
    }

    @Test
    void buscarAusenteRetornaVazio() {
        when(compraPersistenceService.buscarPorIdempotencyKey("x")).thenReturn(Optional.empty());
        assertThat(service.buscarPorIdempotencyKey("x")).isEmpty();
    }
}
