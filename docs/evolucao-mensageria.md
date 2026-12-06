# Evolução do projeto Mensageria (Spring Boot + RabbitMQ)

Guia do que construímos em `C:\projetos\testesx\mensageria`: conceitos, ordem das mudanças e como usar o estado atual.

Comparação Rabbit vs Kafka e badge CI: [`README.md`](../README.md).  
Cobertura (JUnit 5 + Mockito + JaCoCo): [`cobertura-testes.md`](cobertura-testes.md).

---

## 1. Objetivo

Experimentar **mensageria** com **RabbitMQ** em Java/Spring Boot, partindo de um fluxo simples de compra até um desenho com:

- publicação e consumo desacoplados
- idempotência persistente (Redis)
- retry + DLQ
- exchanges **direct**, **topic** e **fanout**
- dois processos (producer e consumer)
- correlation id e health checks
- persistência Postgres + TTL/reprocessamento da DLQ
- OpenTelemetry / Jaeger (trace HTTP → AMQP → consumer)
- Outbox, Prometheus/Grafana e **CI GitHub Actions**
- testes unitários (Mockito) + cobertura JaCoCo

---

## 2. Conceitos (glossário)

| Termo | O que é |
| --- | --- |
| **Broker / RabbitMQ** | Serviço que recebe, guarda e entrega mensagens. |
| **AMQP** | Protocolo usado pelo RabbitMQ. |
| **Producer** | Quem **publica** mensagens (nossa API HTTP). |
| **Consumer** | Quem **consome** da fila e processa (`@RabbitListener`). |
| **Exchange** | Roteador: recebe a mensagem e decide para quais filas vai. |
| **Queue** | Fila onde a mensagem espera o consumer. |
| **Binding** | Ligação exchange ↔ fila (com ou sem routing key). |
| **Routing key** | “Endereço” da mensagem (ex.: `compra.criada`). |
| **Direct** | Entrega quando a routing key bate **exato** com o binding. |
| **Topic** | Entrega por **padrão** (`compra.*`, `compra.criada`). |
| **Fanout** | **Broadcast**: copia para todas as filas ligadas (ignora routing key). |
| **ACK / NACK** | Confirma ou rejeita o processamento da mensagem. |
| **Retry** | Tentativas extras antes de desistir. |
| **DLX / DLQ** | Dead Letter Exchange / Queue: destino das mensagens que falharam de vez. |
| **x-message-ttl** | TTL por fila: mensagem expira (é descartada) se ninguém consumir a tempo. |
| **Idempotência** | Mesma chave de negócio não gera efeito duplicado. |
| **Correlation id** | ID de negócio (`X-Correlation-Id`) nos logs / baggage. |
| **Trace / Span** | Trace = jornada completa; span = um passo (HTTP, publish, listen). |
| **OTLP** | Protocolo para exportar spans (aqui → Jaeger). |

Fluxo mental: **Producer → Exchange → (Binding) → Queue → Consumer**.

---

## 3. O que o Spring Initializr precisava

No início do aprendizado, as dependências essenciais foram:

- **Spring for RabbitMQ** (`spring-boot-starter-amqp`)
- **Spring Web** (`spring-boot-starter-web`) — para `POST` e demos
- **Validation** — validar o body da compra
- Depois: **Redis**, **Actuator**

Infra local via Docker: RabbitMQ (5672 + UI 15672) e Redis (6379).

---

## 4. Linha do tempo — como evoluímos

### Passo 1 — Fluxo de compra + idempotência em memória

- `POST /compras` recebe JSON (`idempotencyKey`, `produtoId`, `quantidade`, `clienteId`).
- Publica na fila via exchange **direct** (`compra.exchange` → `compra.queue`, key `compra.criada`).
- Consumer processa (log / simulação).
- Idempotência com store **em memória**: mesma key → `already_processed` sem republicar.
- Limitação: restart da JVM “esquecia” as keys.

### Passo 2 — Retry + DLQ

- Consumer com retry limitado (ex.: 1 tentativa + 3 retries).
- Produto `SKU-FAIL` força falha para demonstração.
- Após esgotar retries → mensagem vai para **DLX** `compra.dlx` → fila **DLQ** `compra.dlq`.
- Demos: `/compras/demo/ok` e `/compras/demo/falha`.
- Se a fila `compra.queue` já existia sem argumentos de DLX, era preciso recriá-la no Management UI.

### Passo 3 — Exchange topic

- Exchange `compra.topic` com três destinos:
  - `compra.criada` → fila `compra.topic.criada`
  - `compra.cancelada` → fila `compra.topic.cancelada`
  - `compra.*` → fila `compra.topic.audit` (ouve as duas)
- Demos: `/compras/demo/topic/criada` e `/compras/demo/topic/cancelada`.
- Aprendizado: **routing por padrão** e um consumer de auditoria.

### Passo 4 — Fanout (broadcast)

- Exchange `compra.fanout` liga `compra.fanout.email` e `compra.fanout.sms`.
- Um publish chega nos **dois** consumers (email e SMS simulados no log).
- Demo: `/compras/demo/fanout`.
- Aprendizado: notificação em massa sem routing key.

### Passo 5 — Idempotência com Redis

- Store em memória trocado por **Redis** (`SET NX` + TTL ~24h).
- Chaves:
  - `idempotency:producer:{key}` → JSON da resposta
  - `idempotency:consumer:{key}` → marcador `"1"` (já processou)
- Restart da app **não** perde a idempotência.
- Ainda era **um único** processo Spring Boot.
- RedisInsight / `redis-cli` para inspecionar as keys.

### Passo 6 — Separar producer e consumer

Multi-módulo Maven:

```
mensageria/
├── mensageria-comum/     # DTOs, topologia AMQP, store Redis compartilhado
├── producer-api/         # porta 8080 — HTTP + publica
└── consumer-worker/      # porta 8081 — listeners + Actuator
```

- Mesmo RabbitMQ e Redis.
- Subir **consumer primeiro**, depois producer.
- Reflete o desenho real: API escala diferente do worker.

### Passo 7 — Correlation id + health

- Header `X-Correlation-Id` (ou UUID gerado).
- Vai na mensagem AMQP; consumer coloca no **MDC** → logs `[corr=...]`.
- Resposta HTTP devolve o mesmo header.
- Actuator: `/actuator/health` com **rabbit** e **redis** nos dois apps (8080 e 8081).

### Passo 8 — Persistência Postgres

- Tabela `compra` (JPA): key única, produto, qtd, cliente, status, correlationId, timestamps.
- Consumer grava `PROCESSADA` no sucesso; recoverer grava `FALHA` ao esgotar retries.
- Producer: `GET /compras/{idempotencyKey}` lê do banco.
- Redis continua **só** para idempotência de publish/consume.

### Passo 9 — TTL + reprocessamento da DLQ

- `compra.dlq-ttl` (default `24h`) → `x-message-ttl` na fila `compra.dlq`.
- Sem listener automático na DLQ: mensagem estaciona até TTL ou reprocess.
- `POST /admin/dlq/reprocess?max=N` no **consumer-worker** (:8081):
  1. `basicGet` da DLQ  
  2. apaga `idempotency:consumer:{key}` (senão o consumer ignora)  
  3. status `REPROCESSANDO` no Postgres  
  4. republica no `compra.exchange`  
- Mudança de TTL exige recriar a fila no Rabbit (`.\scripts\recriar-compra-dlq.ps1` ou Delete na UI). Sem isso: `PRECONDITION_FAILED` / `inequivalent arg 'x-message-ttl'`.

### Passo 10 — OpenTelemetry + Jaeger

- `spring-boot-starter-opentelemetry` nos dois apps.
- Export OTLP **traces** → Jaeger (`:4318/v1/traces`, UI `:16686`).
- Metrics OTLP **off** (`management.otlp.metrics.export.enabled=false`) — Jaeger não serve `/v1/metrics`.
- Observation no RabbitTemplate e nos listeners → mesmo `traceId` HTTP → AMQP → consumer.
- `X-Correlation-Id` como baggage; sem header, correlation = `traceId`.
- Logs: `[corr=... trace=...]`.
- Desligar traces: `management.tracing.export.enabled=false`.

### Passo 11 — Transactional Outbox

- POST `/compras` grava **compra + outbox** na mesma TX (`RECEBIDA` + `PENDING`).
- `OutboxPublisher` (scheduler no producer) lê PENDING → Rabbit → `SENT`.
- Não publica direto no POST (evita “commit OK / broker down”).
- Redis continua idempotência de API; consumer idempotência absorve republish se crash entre publish e SENT.
- Demos topic/fanout e reprocess DLQ: publish direto (atalhos).

### Passo 12 — Prometheus + Grafana

- `micrometer-registry-prometheus` + `/actuator/prometheus` nos dois apps.
- Gauges: compras/outbox no Postgres, depth Rabbit (`compra.queue` / `compra.dlq`).
- Contadores: accepted, already_processed, outbox published, processada, falhada.
- Compose: Prometheus `:9090`, Grafana `:3000` (admin/admin), dashboard **Mensageria Lab**.

### Passo 13 — CI GitHub Actions

- Workflow: `.github/workflows/ci.yml`
- `ubuntu-latest` + JDK 21 + Docker (Testcontainers)
- Comando: `./mvnw -B -pl producer-api,consumer-worker -am test`
- Triggers: push/PR em `main` / `master` / `hom` / `dev`

---

## 5. Arquitetura atual (visão rápida)

```text
Cliente HTTP
    │  POST /compras (+ X-Correlation-Id)
    │  GET  /compras/{idempotencyKey}
    │  POST /admin/dlq/reprocess  (consumer :8081)
    ▼
producer-api :8080  ──OTLP──┐
    │  Redis idempotência   │
    │  TX: compra+outbox    │
    │  scheduler → AMQP     ▼
RabbitMQ                 Jaeger UI :16686
    ├── direct → queue → DLQ
    ├── topic / fanout
    ▼
consumer-worker :8081 ──OTLP──┘
    │  Redis / Postgres / admin DLQ
    └─ logs [corr=... trace=...]
```

Infra Docker: RabbitMQ + Redis + Postgres + Jaeger + Prometheus + Grafana (`docker compose up -d`).

---

## 6. Como rodar hoje

```bash
cd C:\projetos\testesx\mensageria
docker compose up -d
.\mvnw.cmd -q clean install -DskipTests

# Terminal 1 — consumer primeiro
.\mvnw.cmd -pl consumer-worker -am spring-boot:run

# Terminal 2 — producer
.\mvnw.cmd -pl producer-api -am spring-boot:run
```

### Compra com idempotência e correlation

```bash
curl -s -D - -X POST http://localhost:8080/compras \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-corr-123" \
  -d "{\"idempotencyKey\":\"compra-doc-1\",\"produtoId\":\"SKU-1\",\"quantidade\":2,\"clienteId\":\"cli-9\"}"
```

- 1ª vez → **202** `accepted`
- Reenvio (mesma key) → **200** `already_processed`
- Logs dos dois apps com `[corr=demo-corr-123]`
- Depois do consumer: `GET http://localhost:8080/compras/compra-doc-1` → status `PROCESSADA`

### Demos úteis

| Endpoint | Efeito |
| --- | --- |
| `POST /compras/demo/ok` | Caminho feliz direct |
| `POST /compras/demo/falha` | Retry → DLQ (`SKU-FAIL`) |
| `POST /compras/demo/topic/criada` | Topic criada + audit |
| `POST /compras/demo/topic/cancelada` | Topic cancelada + audit |
| `POST /compras/demo/fanout` | Email + SMS |

### Observabilidade

- Health producer: http://localhost:8080/actuator/health  
- Health consumer: http://localhost:8081/actuator/health  
- Rabbit UI: http://localhost:15672 (`guest` / `guest`)  
- Redis: RedisInsight em `localhost:6379`  
- Postgres: `localhost:5432` (db/user/pass `mensageria`)
- Jaeger: http://localhost:16686
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (`admin`/`admin`) → Mensageria Lab

### Ver um trace de ponta a ponta

```bash
curl -si -X POST http://localhost:8080/compras \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-otel-1" \
  -d "{\"idempotencyKey\":\"compra-otel-1\",\"produtoId\":\"SKU-1\",\"quantidade\":1,\"clienteId\":\"cli-9\"}"
```

No Jaeger: Search → service `producer-api` → abrir o trace (HTTP + publish + listener no `consumer-worker`).

Desligar export: `management.tracing.export.enabled=false` (ou parar o container `jaeger`).

---

## 7. O que cada peça “guarda”

| Onde | Conteúdo |
| --- | --- |
| Redis `idempotency:producer:*` | Resposta JSON da compra (evita republicar) |
| Redis `idempotency:consumer:*` | `"1"` = já processou (evita reprocessar) |
| Postgres `compra` | Estado (`RECEBIDA` → `PROCESSADA` / `FALHA` / `REPROCESSANDO`) |
| Postgres `outbox` | Intenção de publish (`PENDING` → `SENT`) |
| Fila `compra.dlq` | Mensagens estacionadas (TTL `compra.dlq-ttl`); FALHA já gravada no recoverer |
| Logs `[corr=...]` | Mesmo id do HTTP → AMQP → consumer |

---

## 8. Por que essa ordem de evolução?

1. **Direct + idempotência** — base do fluxo de negócio.  
2. **Retry/DLQ** — falha controlada sem perder mensagem.  
3. **Topic / Fanout** — padrões de roteamento reais.  
4. **Redis** — idempotência de verdade (sobrevive a restart).  
5. **Dois apps** — desacoplamento operacional.  
6. **Correlation + health** — operação e diagnóstico.  
7. **Postgres** — estado da compra consultável (Redis ≠ banco de domínio).  
8. **TTL + reprocess DLQ** — estacionar falhas e recuperar com controle operacional.  
9. **OpenTelemetry** — ver a jornada HTTP → fila → worker num único trace.  
10. **Outbox** — persistir o “quero publicar” junto do negócio; o broker fica assíncrono e confiável.  
11. **Prometheus/Grafana** — depth de fila, outbox e contadores do fluxo.  
12. **CI** — build+test no GitHub Actions com Testcontainers.

Cada passo manteve o anterior funcionando; o projeto é um laboratório incremental, não um big-bang.

---

## 9. Testcontainers (Rabbit + Redis + Postgres)

```bash
cd C:\projetos\testesx\mensageria
.\mvnw.cmd -pl producer-api,consumer-worker -am test
```

- Docker precisa estar rodando.
- `CompraProducerIdempotencyTest` — publicação + idempotência Redis.
- `CompraConsultaTest` — GET lendo Postgres.
- `CompraConsumerTest` — `PROCESSADA` / `FALHA` + msg na DLQ.
- `DlqReprocessTest` — reprocess admin limpa Redis e chega em `PROCESSADA`.
- `OutboxPatternTest` — POST → outbox → Rabbit.

### Ver outbox

```bash
docker exec -it mensageria-postgres psql -U mensageria -d mensageria \
  -c "SELECT id, idempotency_key, status, sent_at FROM outbox ORDER BY id DESC LIMIT 5;"
```

### Smoke manual (DLQ)

```bash
# 1) falha controlada
curl -s -X POST http://localhost:8080/compras/demo/falha
# 2) confira FALHA + mensagem na UI Rabbit (fila compra.dlq)
curl -s http://localhost:8080/compras/<idempotencyKey-do-response>
# 3) reprocess (vai falhar de novo se ainda for SKU-FAIL — use payload válido na DLQ para sucesso)
curl -s -X POST "http://localhost:8081/admin/dlq/reprocess?max=10"
```

## 10. Publicar no GitHub

1. Crie um repositório vazio no GitHub (sem README remoto, para evitar conflito).  
2. No diretório local:

```bash
cd C:\projetos\testesx\mensageria
git init   # se ainda não for repo
git add .
git commit -m "feat: lab mensageria Spring Boot + RabbitMQ completo"
git branch -M main
git remote add origin git@github.com:<seu-usuario>/<seu-repo>.git
git push -u origin main
```

3. Confira a Action **CI** em *Actions* do repositório (precisa passar o job *Build & Testcontainers*).

---

*Documento gerado no Project Mensageria RabbitMQ Spring — lab completo com Outbox, observabilidade e CI.*
