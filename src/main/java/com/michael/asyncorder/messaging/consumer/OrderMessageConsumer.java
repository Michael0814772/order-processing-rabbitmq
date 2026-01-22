package com.michael.asyncorder.messaging.consumer;

import com.michael.asyncorder.dto.OrderMessage;
import com.michael.asyncorder.messaging.config.RabbitMQConfig;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class OrderMessageConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(OrderMessageConsumer.class);

    @RabbitListener(
            queues = RabbitMQConfig.ORDER_QUEUE,
            containerFactory = "rabbitListenerContainerFactory"
    )
    public void handleOrderCreated(
            OrderMessage message,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag
    ) {
        try {
            log.info("Received order: {}", message.getOrderId());

            // ---- BUSINESS LOGIC (simulate work) ----
            processOrder(message);

            // ---- ACK on success ----
            channel.basicAck(deliveryTag, false);
            log.info("✅ Order processed successfully: {}", message.getOrderId());

        } catch (Exception ex) {
            log.error("❌ Order processing failed: {}", message.getOrderId(), ex);

            try {
                // Reject and DO NOT requeue → goes to DLQ
                channel.basicReject(deliveryTag, false);
            } catch (Exception ackEx) {
                log.error("Failed to reject message", ackEx);
            }
        }
    }

    private void processOrder(OrderMessage message) {
        // simulate real processing
        log.info("Processing payment for amount {} {}",
                message.getAmount(), message.getCurrency());

        // Uncomment to test DLQ
         if (message.getAmount().intValue() > 20000) {
             throw new RuntimeException("Simulated payment failure");
         }
    }
}