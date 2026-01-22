package com.michael.asyncorder.controller;

import com.michael.asyncorder.dto.CreateOrderRequest;
import com.michael.asyncorder.dto.OrderMessage;
import com.michael.asyncorder.messaging.producer.OrderMessageProducer;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.UUID;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private static final Logger logger =
            LoggerFactory.getLogger(OrderController.class);

    private final OrderMessageProducer producer;

    public OrderController(OrderMessageProducer producer) {
        this.producer = producer;
    }

    @PostMapping
    public ResponseEntity<String> createOrder(
            @Valid @RequestBody CreateOrderRequest request) {
        logger.info("Received order creation request for customer: {}",
                request.getCustomerId());

        OrderMessage message = new OrderMessage();
        message.setOrderId(UUID.randomUUID());
        message.setCustomerId(request.getCustomerId());
        message.setAmount(request.getAmount());
        message.setCurrency(request.getCurrency());
        message.setCreatedAt(LocalDateTime.now());

        logger.info("Sending order message: {}", message);

        producer.sendOrderCreatedMessage(message);

        return ResponseEntity.accepted()
                .body("Order accepted for processing");
    }
}
