package com.michael.asyncorder.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public class ProcessedMessageRepository {

    private final JdbcTemplate jdbcTemplate;

    public ProcessedMessageRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public boolean exists(UUID idempotencyKey) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(1) FROM processed_messages WHERE idempotency_key = ?",
                Integer.class,
                idempotencyKey
        );
        return count != null && count > 0;
    }

    public boolean markAsProcessed(UUID idempotencyKey) {
        try {
            jdbcTemplate.update(
                    "INSERT INTO processed_messages (idempotency_key) VALUES (?)",
                    idempotencyKey
            );
            return true; // first time
        } catch (Exception ex) {
            return false; // already processed
        }
    }
}