package br.com.eurekacode.mensageria.idempotency;

import java.util.Optional;

/**
 * Store de idempotência (Redis).
 * Chaves sobrevivem a restart da aplicação.
 */
public interface IdempotencyStore<T> {

    Optional<T> get(String key);

    /**
     * @return {@code true} se a chave foi registrada agora; {@code false} se já existia
     */
    boolean putIfAbsent(String key, T value);

    boolean alreadyExists(String key);

    /**
     * Remove a chave (ex.: liberar idempotência do consumer antes de reprocessar DLQ).
     *
     * @return {@code true} se a chave existia e foi removida
     */
    boolean delete(String key);
}
