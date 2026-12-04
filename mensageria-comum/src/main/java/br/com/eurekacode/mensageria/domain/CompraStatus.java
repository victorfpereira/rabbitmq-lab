package br.com.eurekacode.mensageria.domain;

public enum CompraStatus {
    /** Aceita no producer (mesma TX do outbox); ainda não consumida. */
    RECEBIDA,
    PROCESSADA,
    FALHA,
    REPROCESSANDO
}
