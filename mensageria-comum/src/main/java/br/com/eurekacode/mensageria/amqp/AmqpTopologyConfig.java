package br.com.eurekacode.mensageria.amqp;

import java.time.Duration;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Topologia compartilhada: producer e consumer declaram os mesmos recursos
 * (RabbitAdmin é idempotente só quando os argumentos coincidem).
 * <p>
 * Mudança de {@code compra.dlq-ttl} (x-message-ttl) em fila já existente gera
 * {@code PRECONDITION_FAILED}. Não usamos {@code ignoreDeclarationExceptions}
 * para não mascarar outros erros — recriar a fila: {@code scripts/recriar-compra-dlq.ps1}.
 */
@Configuration
public class AmqpTopologyConfig {

    @Value("${compra.exchange}")
    private String exchangeName;

    @Value("${compra.queue}")
    private String queueName;

    @Value("${compra.routing-key}")
    private String routingKey;

    @Value("${compra.dlx}")
    private String dlxName;

    @Value("${compra.dlq}")
    private String dlqName;

    @Value("${compra.dlq-routing-key}")
    private String dlqRoutingKey;

    @Value("${compra.dlq-ttl:0}")
    private Duration dlqTtl;

    @Value("${compra.topic.exchange}")
    private String topicExchangeName;

    @Value("${compra.topic.queue-criada}")
    private String topicQueueCriada;

    @Value("${compra.topic.queue-cancelada}")
    private String topicQueueCancelada;

    @Value("${compra.topic.queue-audit}")
    private String topicQueueAudit;

    @Value("${compra.topic.binding-criada}")
    private String topicBindingCriada;

    @Value("${compra.topic.binding-cancelada}")
    private String topicBindingCancelada;

    @Value("${compra.topic.binding-audit}")
    private String topicBindingAudit;

    @Value("${compra.fanout.exchange}")
    private String fanoutExchangeName;

    @Value("${compra.fanout.queue-email}")
    private String fanoutQueueEmail;

    @Value("${compra.fanout.queue-sms}")
    private String fanoutQueueSms;

    @Bean
    @ConditionalOnMissingBean(AmqpAdmin.class)
    public RabbitAdmin rabbitAdmin(ConnectionFactory connectionFactory) {
        return new RabbitAdmin(connectionFactory);
    }

    @Bean
    public DirectExchange compraExchange() {
        return new DirectExchange(exchangeName);
    }

    @Bean
    public DirectExchange compraDlx() {
        return new DirectExchange(dlxName);
    }

    @Bean
    public Queue compraQueue() {
        return QueueBuilder.durable(queueName)
                .deadLetterExchange(dlxName)
                .deadLetterRoutingKey(dlqRoutingKey)
                .build();
    }

    @Bean
    public Queue compraDlq() {
        QueueBuilder builder = QueueBuilder.durable(dlqName);
        if (dlqTtl != null && !dlqTtl.isZero() && !dlqTtl.isNegative()) {
            // x-message-ttl: mensagem expira e é descartada se ninguém reprocessar a tempo
            builder.withArgument("x-message-ttl", dlqTtl.toMillis());
        }
        return builder.build();
    }

    @Bean
    public Binding compraBinding(Queue compraQueue, DirectExchange compraExchange) {
        return BindingBuilder.bind(compraQueue).to(compraExchange).with(routingKey);
    }

    @Bean
    public Binding compraDlqBinding(Queue compraDlq, DirectExchange compraDlx) {
        return BindingBuilder.bind(compraDlq).to(compraDlx).with(dlqRoutingKey);
    }

    @Bean
    public TopicExchange compraTopicExchange() {
        return new TopicExchange(topicExchangeName);
    }

    @Bean
    public Queue compraTopicCriadaQueue() {
        return QueueBuilder.durable(topicQueueCriada).build();
    }

    @Bean
    public Queue compraTopicCanceladaQueue() {
        return QueueBuilder.durable(topicQueueCancelada).build();
    }

    @Bean
    public Queue compraTopicAuditQueue() {
        return QueueBuilder.durable(topicQueueAudit).build();
    }

    @Bean
    public Binding compraTopicCriadaBinding(Queue compraTopicCriadaQueue, TopicExchange compraTopicExchange) {
        return BindingBuilder.bind(compraTopicCriadaQueue).to(compraTopicExchange).with(topicBindingCriada);
    }

    @Bean
    public Binding compraTopicCanceladaBinding(
            Queue compraTopicCanceladaQueue,
            TopicExchange compraTopicExchange
    ) {
        return BindingBuilder.bind(compraTopicCanceladaQueue).to(compraTopicExchange).with(topicBindingCancelada);
    }

    @Bean
    public Binding compraTopicAuditBinding(Queue compraTopicAuditQueue, TopicExchange compraTopicExchange) {
        return BindingBuilder.bind(compraTopicAuditQueue).to(compraTopicExchange).with(topicBindingAudit);
    }

    @Bean
    public FanoutExchange compraFanoutExchange() {
        return new FanoutExchange(fanoutExchangeName);
    }

    @Bean
    public Queue compraFanoutEmailQueue() {
        return QueueBuilder.durable(fanoutQueueEmail).build();
    }

    @Bean
    public Queue compraFanoutSmsQueue() {
        return QueueBuilder.durable(fanoutQueueSms).build();
    }

    @Bean
    public Binding compraFanoutEmailBinding(Queue compraFanoutEmailQueue, FanoutExchange compraFanoutExchange) {
        return BindingBuilder.bind(compraFanoutEmailQueue).to(compraFanoutExchange);
    }

    @Bean
    public Binding compraFanoutSmsBinding(Queue compraFanoutSmsQueue, FanoutExchange compraFanoutExchange) {
        return BindingBuilder.bind(compraFanoutSmsQueue).to(compraFanoutExchange);
    }

    @Bean
    public MessageConverter jacksonMessageConverter() {
        // trusted packages: fromMessage() no reprocess da DLQ (header __TypeId__)
        return new JacksonJsonMessageConverter("br.com.eurekacode.mensageria.dto");
    }
}
