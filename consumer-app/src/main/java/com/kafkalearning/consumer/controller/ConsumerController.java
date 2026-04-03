package com.kafkalearning.consumer.controller;

import com.kafkalearning.consumer.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * REST API for monitoring the consumer app.
 */
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class ConsumerController {

    private final TransactionRepository transactionRepository;

    @GetMapping("/transactions/stats")
    public ResponseEntity<Map<String, Object>> getStats() {
        return ResponseEntity.ok(Map.of(
                "totalTransactions", transactionRepository.count()
        ));
    }
}
