package com.kafkalearning.consumer.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * DTO matching the producer's Transaction structure.
 * Used for Kafka deserialization.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TransactionMessage implements Serializable {

    private String id;
    private LocalDateTime timestamp;
    private String userId;
    private BigDecimal amount;
}
