package com.michael.asyncorder.messaging.consumer;

import com.michael.asyncorder.dto.OrderMessage;
import com.michael.asyncorder.messaging.config.RabbitMQConfig;
import com.michael.asyncorder.repository.ProcessedMessageRepository;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.UUID;

@Component
public class OrderMessageConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(OrderMessageConsumer.class);

    private final RabbitTemplate rabbitTemplate;
    private final ProcessedMessageRepository processedMessageRepository;

    public OrderMessageConsumer(RabbitTemplate rabbitTemplate, ProcessedMessageRepository processedMessageRepository) {
        this.rabbitTemplate = rabbitTemplate;
        this.processedMessageRepository = processedMessageRepository;
    }

    @RabbitListener(
            queues = RabbitMQConfig.ORDER_QUEUE,
            containerFactory = "rabbitListenerContainerFactory"
    )
    public void handleOrderCreated(
            OrderMessage message,
            Channel channel,
            Message amqpMessage,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag
    ) throws IOException {
        log.info("handleOrderCreated | Received order message: {}", message);

        UUID orderId = message.getOrderId();

        // 🔐 IDEMPOTENCY CHECK
        // 🔁 DUPLICATE CHECK ONLY
        if (processedMessageRepository.exists(orderId)) {
            log.warn("handleOrderCreated | Duplicate message detected for order {}", orderId);
            channel.basicAck(deliveryTag, false);
            return;
        }

        int retryCount = getRetryCount(amqpMessage);

        try {
            processOrder(message);
            processedMessageRepository.markAsProcessed(orderId);
            ackSuccess(channel, deliveryTag, orderId);
        } catch (Exception ex) {
            retryCount++;
            handleFailure(message, retryCount);
            channel.basicAck(deliveryTag, false);
        }
    }

    private void ackSuccess(Channel channel, long deliveryTag, UUID orderId) throws IOException {
        channel.basicAck(deliveryTag, false);
        log.info("Order processed successfully: {}", orderId);
    }

    private int getRetryCount(Message message) {
        Object val = message.getMessageProperties().getHeaders().get("x-retry-count");
        return val instanceof Number ? ((Number) val).intValue() : 0;
    }

    private void handleFailure(OrderMessage msg, int retryCount) {
        switch (retryCount) {
            case 1:
                sendToRetry(msg, retryCount, RabbitMQConfig.RETRY_1_KEY);
                log.warn("Order {} failed, sent to retry {}", msg.getOrderId(), retryCount);
                break;
            case 2:
                sendToRetry(msg, retryCount, RabbitMQConfig.RETRY_2_KEY);
                log.warn("Order {} failed, sent to retry {}", msg.getOrderId(), retryCount);
                break;
            default:
                sendToDLQ(msg, retryCount);
                log.error("Order {} exhausted retries, sent to DLQ", msg.getOrderId());
        }
    }

    private void processOrder(OrderMessage message) {
        // simulate real processing
        log.info("handleOrderCreated | Processing payment for amount {} {}",
                message.getAmount(), message.getCurrency());

        // Uncomment to test DLQ
        if (message.getAmount().intValue() > 20000) {
            throw new RuntimeException("Simulated payment failure");
        }
    }

    private void sendToRetry(OrderMessage msg, int retryCount, String routingKey) {
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.ORDER_EXCHANGE,
                routingKey,
                msg,
                m -> {
                    m.getMessageProperties()
                            .getHeaders()
                            .put("x-retry-count", retryCount);
                    return m;
                }
        );
    }

    private void sendToDLQ(OrderMessage msg, int retryCount) {
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.ORDER_EXCHANGE,
                RabbitMQConfig.ORDER_FAILED_ROUTING_KEY,
                msg,
                m -> {
                    m.getMessageProperties()
                            .getHeaders()
                            .put("x-retry-count", retryCount);
                    return m;
                }
        );
    }
}