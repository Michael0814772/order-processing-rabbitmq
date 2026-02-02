package com.michael.asyncorder.messaging.config;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.amqp.support.converter.SimpleMessageConverter;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class RabbitMQConfig {

    private static final Logger logger = LoggerFactory.getLogger(RabbitMQConfig.class);

    // Exchange
    public static final String ORDER_EXCHANGE = "order.exchange";

    // Queues
    public static final String ORDER_QUEUE = "order.processing.queue";
    public static final String ORDER_DLQ = "order.processing.dlq";

    // Routing Keys
    public static final String ORDER_CREATED_ROUTING_KEY = "order.created";
    public static final String ORDER_FAILED_ROUTING_KEY = "order.failed";

    // Retry Queues
    public static final String RETRY_1_QUEUE = "order.processing.retry.1";
    public static final String RETRY_2_QUEUE = "order.processing.retry.2";

    public static final String RETRY_1_KEY = "order.retry.1";
    public static final String RETRY_2_KEY = "order.retry.2";

    @PostConstruct
    public void init() {
        logger.info("RabbitMQConfig loaded");
    }

    @Bean
    public CommandLineRunner connectionValidator(ConnectionFactory connectionFactory) {
        return args -> {
            try {
                logger.info("Attempting to connect to RabbitMQ...");
                Connection connection = connectionFactory.createConnection();
                if (connection.isOpen()) {
                    logger.info("✓ Successfully connected to RabbitMQ!");
                    logger.info("Connection details: {}", connection.getDelegate());
                    connection.close();
                    logger.info("✓ Connection test completed successfully");
                } else {
                    logger.error("✗ Failed to establish connection to RabbitMQ - connection is null or closed");
                    throw new RuntimeException("RabbitMQ connection is null or closed");
                }
            } catch (Exception e) {
                logger.error("✗ Failed to connect to RabbitMQ: {}", e.getMessage(), e);
                logger.error("Please verify:");
                logger.error("  1. RabbitMQ server is running (check: rabbitmq-diagnostics status)");
                logger.error("  2. Host and port are correct (current: localhost:5672)");
                logger.error("  3. Username and password are correct (current: asyncuser)");
                logger.error("  4. User has proper permissions (check: rabbitmqctl list_user_permissions asyncuser)");
                throw new RuntimeException("RabbitMQ connection failed", e);
            }
        };
    }

    @Bean
    public MessageConverter jsonMessageConverter() {
        return new JacksonJsonMessageConverter();
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(jsonMessageConverter());
        return template;
    }

    @Bean
    public AmqpAdmin amqpAdmin(ConnectionFactory connectionFactory) {
        RabbitAdmin rabbitAdmin = new RabbitAdmin(connectionFactory);
        rabbitAdmin.setAutoStartup(true);
        rabbitAdmin.afterPropertiesSet();
        logger.info("RabbitAdmin initialized with auto-startup enabled");
        return rabbitAdmin;
    }

    @Bean
    public DirectExchange orderExchange() {
        return new DirectExchange(ORDER_EXCHANGE);
    }

    @Bean
    public Queue orderProcessingQueue() {
        Map<String, Object> args = new HashMap<>();
        args.put("x-dead-letter-exchange", ORDER_EXCHANGE);
        args.put("x-dead-letter-routing-key", ORDER_FAILED_ROUTING_KEY);

        return QueueBuilder.durable(ORDER_QUEUE)
                .withArguments(args)
                .build();
    }

    @Bean
    public Queue orderDeadLetterQueue() {
        return QueueBuilder.durable(ORDER_DLQ).build();
    }

    @Bean
    public Binding orderProcessingBinding() {
        return BindingBuilder
                .bind(orderProcessingQueue())
                .to(orderExchange())
                .with(ORDER_CREATED_ROUTING_KEY);
    }

    @Bean
    public Binding orderDlqBinding() {
        return BindingBuilder
                .bind(orderDeadLetterQueue())
                .to(orderExchange())
                .with(ORDER_FAILED_ROUTING_KEY);
    }

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            MessageConverter jsonMessageConverter
    ) {
        SimpleRabbitListenerContainerFactory factory =
                new SimpleRabbitListenerContainerFactory();

        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(jsonMessageConverter);
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);

        return factory;
    }

    @Bean
    public Queue retryQueue1() {
        return QueueBuilder.durable(RETRY_1_QUEUE)
                .withArgument("x-message-ttl", 10_000)
                .withArgument("x-dead-letter-exchange", ORDER_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", ORDER_CREATED_ROUTING_KEY)
                .build();
    }

    @Bean
    public Queue retryQueue2() {
        return QueueBuilder.durable(RETRY_2_QUEUE)
                .withArgument("x-message-ttl", 30_000)
                .withArgument("x-dead-letter-exchange", ORDER_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", ORDER_CREATED_ROUTING_KEY)
                .build();
    }

    @Bean
    public Binding retry1Binding() {
        return BindingBuilder.bind(retryQueue1())
                .to(orderExchange())
                .with(RETRY_1_KEY);
    }

    @Bean
    public Binding retry2Binding() {
        return BindingBuilder.bind(retryQueue2())
                .to(orderExchange())
                .with(RETRY_2_KEY);
    }
}