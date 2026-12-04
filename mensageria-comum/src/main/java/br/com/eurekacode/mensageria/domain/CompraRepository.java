package br.com.eurekacode.mensageria.domain;

import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface CompraRepository extends JpaRepository<Compra, Long> {

    Optional<Compra> findByIdempotencyKey(String idempotencyKey);

    long countByStatus(CompraStatus status);
}
