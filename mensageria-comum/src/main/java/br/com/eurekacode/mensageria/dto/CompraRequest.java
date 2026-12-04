package br.com.eurekacode.mensageria.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record CompraRequest(
        String idempotencyKey,

        @NotBlank(message = "produtoId é obrigatório")
        String produtoId,

        @NotNull(message = "quantidade é obrigatória")
        @Min(value = 1, message = "quantidade deve ser no mínimo 1")
        Integer quantidade,

        @NotBlank(message = "clienteId é obrigatório")
        String clienteId
) {
}
