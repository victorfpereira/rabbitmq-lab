package br.com.eurekacode.mensageria.dto;

import br.com.eurekacode.mensageria.domain.Compra;
import br.com.eurekacode.mensageria.domain.CompraStatus;
import java.time.Instant;

public record CompraView(
        Long id,
        String idempotencyKey,
        String produtoId,
        Integer quantidade,
        String clienteId,
        CompraStatus status,
        String correlationId,
        Instant createdAt,
        Instant updatedAt
) {

    public static CompraView from(Compra compra) {
        return new CompraView(
                compra.getId(),
                compra.getIdempotencyKey(),
                compra.getProdutoId(),
                compra.getQuantidade(),
                compra.getClienteId(),
                compra.getStatus(),
                compra.getCorrelationId(),
                compra.getCreatedAt(),
                compra.getUpdatedAt()
        );
    }
}
