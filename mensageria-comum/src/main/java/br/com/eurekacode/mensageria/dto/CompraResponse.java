package br.com.eurekacode.mensageria.dto;

public record CompraResponse(
        String status,
        String idempotencyKey,
        String message,
        CompraRequest compra
) {

    public static CompraResponse accepted(CompraRequest compra) {
        return new CompraResponse(
                CompraResponseStatus.ACCEPTED.value(),
                compra.idempotencyKey(),
                "Compra aceita (outbox PENDING); o publisher dedicará a mensagem ao Rabbit",
                compra
        );
    }

    public static CompraResponse alreadyProcessed(CompraRequest compra, CompraResponse previous) {
        return new CompraResponse(
                CompraResponseStatus.ALREADY_PROCESSED.value(),
                compra.idempotencyKey(),
                "Compra já processada anteriormente; retornando resultado anterior",
                previous != null ? previous.compra() : compra
        );
    }

    public boolean isAlreadyProcessed() {
        return CompraResponseStatus.ALREADY_PROCESSED.matches(status);
    }
}
