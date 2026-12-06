package br.com.eurekacode.mensageria.dto;

import static org.assertj.core.api.Assertions.assertThat;

import br.com.eurekacode.mensageria.domain.Compra;
import br.com.eurekacode.mensageria.domain.CompraStatus;
import org.junit.jupiter.api.Test;

class CompraViewTest {

    @Test
    void fromCopiaCamposDaEntidade() {
        Compra compra = new Compra();
        compra.setIdempotencyKey("k1");
        compra.setProdutoId("SKU");
        compra.setQuantidade(2);
        compra.setClienteId("cli");
        compra.setStatus(CompraStatus.RECEBIDA);
        compra.setCorrelationId("corr");

        CompraView view = CompraView.from(compra);
        assertThat(view.idempotencyKey()).isEqualTo("k1");
        assertThat(view.produtoId()).isEqualTo("SKU");
        assertThat(view.quantidade()).isEqualTo(2);
        assertThat(view.status()).isEqualTo(CompraStatus.RECEBIDA);
        assertThat(view.correlationId()).isEqualTo("corr");
    }
}
