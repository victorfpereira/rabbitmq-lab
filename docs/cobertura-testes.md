# Cobertura de testes (rabbitmq-lab)

## Stack

| Camada | Ferramenta |
|--------|------------|
| Unitários | **JUnit 5 + Mockito** (`@ExtendWith(MockitoExtension.class)`, `@Mock`) |
| Integração | Spring Boot Test + Testcontainers (RabbitMQ / Redis / Postgres) |
| Cobertura | **JaCoCo** (`mvn test` → `*/target/site/jacoco/index.html`) |

## O que cobrimos

- Domínio comum: persistência Compra, Redis idempotency, counters/gauges, correlation/trace
- Producer: publicação via outbox, write/publisher, demos topic/fanout, consulta
- Consumer: listener compra, recoverer → DLQ, reprocess admin, validação `max`

## Gaps fora de escopo (proxies no lugar)

| Gap | Por quê | Proxy no lab |
|-----|---------|--------------|
| Jaeger UI / collector real | Exige stack OTel externa e asserts de UI | App sobe com OTel; correlation + MDC nos unitários |
| Grafana dashboards | UI/ops, não código Java | Contadores Micrometer + scrape Prometheus no compose |
| Dois JVMs producer+consumer juntos | Orquestração multi-processo | ITs por app com Testcontainers |
| TTL real da DLQ (`x-message-ttl`) | Tempo de wall-clock | Fila DLQ criada + reprocess admin IT |
| Auth no admin DLQ | YAGNI consciente neste lab (aberto) | Documentado no README; kafka-lab cobre Basic |
| Topologia AMQP bean a bean | Wiring Spring + broker | `AmqpTopologyConfig` exercitado pelos ITs |

## JaCoCo

```bash
./mvnw -B -pl producer-api,consumer-worker -am test   # precisa Docker para ITs
# abrir */target/site/jacoco/index.html
```

Relatórios por módulo após `test` (unitários + ITs). Meta didática: cobrir lógica de negócio enxuta com Mockito; configs Spring (`AmqpTopologyConfig`), listeners demo topic/fanout e UI de observabilidade ficam nos ITs / gaps aceitáveis acima.

Sem Docker, os ITs são pulados (`@Testcontainers(disabledWithoutDocker = true)`) — o relatório local fica mais baixo; no CI o runner tem Docker e exerce o caminho completo.
