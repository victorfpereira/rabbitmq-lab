package br.com.eurekacode.mensageria.dto;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CompraResponseTest {

    @Test
    void acceptedEAlreadyProcessed() {
        CompraRequest req = new CompraRequest("k1", "SKU", 1, "cli");
        CompraResponse accepted = CompraResponse.accepted(req);
        assertThat(accepted.isAlreadyProcessed()).isFalse();
        assertThat(accepted.status()).isEqualTo(CompraResponseStatus.ACCEPTED.value());

        CompraResponse dup = CompraResponse.alreadyProcessed(req, accepted);
        assertThat(dup.isAlreadyProcessed()).isTrue();
        assertThat(dup.compra()).isEqualTo(req);

        CompraResponse dupSemPrev = CompraResponse.alreadyProcessed(req, null);
        assertThat(dupSemPrev.compra()).isEqualTo(req);
    }
}
