package com.michael.asyncorder.messaging.consumer;

import com.michael.asyncorder.dto.OrderMessage;
import com.michael.asyncorder.repository.ProcessedMessageRepository;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import org.springframework.amqp.core.MessagePostProcessor;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderMessageConsumerTest {

    @Mock
    private RabbitTemplate rabbitTemplate;

    @Mock
    private ProcessedMessageRepository processedMessageRepository;

    @Mock
    private Channel channel;

    private OrderMessageConsumer consumer;

    private OrderMessage orderMessage;
    private Message amqpMessage;
    private static final long DELIVERY_TAG = 42L;

    @BeforeEach
    void setUp() {
        consumer = new OrderMessageConsumer(rabbitTemplate, processedMessageRepository);

        UUID orderId = UUID.fromString("7c8b1ee9-620b-40d8-93a7-df8c87c72be9");
        orderMessage = new OrderMessage();
        orderMessage.setOrderId(orderId);
        orderMessage.setCustomerId(UUID.fromString("970e8400-e29b-41d4-a716-446695440000"));
        orderMessage.setAmount(new BigDecimal("100.00"));
        orderMessage.setCurrency("NGN");
        orderMessage.setCreatedAt(LocalDateTime.now());

        MessageProperties properties = new MessageProperties();
        properties.setHeaders(Map.of("x-retry-count", 0));
        amqpMessage = new Message(new byte[0], properties);
    }

    @Test
    void handleOrderCreated_whenOrderAlreadyProcessed_acksWithoutProcessing() throws IOException {
        UUID orderId = orderMessage.getOrderId();
        when(processedMessageRepository.exists(orderId)).thenReturn(true);

        consumer.handleOrderCreated(orderMessage, channel, amqpMessage, DELIVERY_TAG);

        ArgumentCaptor<Long> deliveryTagCaptor = ArgumentCaptor.forClass(Long.class);
        verify(channel).basicAck(deliveryTagCaptor.capture(), eq(false));
        assertThat(deliveryTagCaptor.getValue()).isEqualTo(DELIVERY_TAG);

        verify(processedMessageRepository).exists(orderId);
        verify(processedMessageRepository, never()).markAsProcessed(any());
        verify(rabbitTemplate, never()).convertAndSend(anyString(), anyString(), any(), any(MessagePostProcessor.class));
    }

    @Test
    void handleOrderCreated_whenOrderNotProcessed_processesAndMarksAsProcessed() throws IOException {
        UUID orderId = orderMessage.getOrderId();
        when(processedMessageRepository.exists(orderId)).thenReturn(false);

        consumer.handleOrderCreated(orderMessage, channel, amqpMessage, DELIVERY_TAG);

        verify(processedMessageRepository).exists(orderId);
        verify(processedMessageRepository).markAsProcessed(orderId);
        verify(channel).basicAck(DELIVERY_TAG, false);
    }
}
