package com.kafkalearning.producer.controller;

import com.kafkalearning.producer.model.Transaction;
import com.kafkalearning.producer.service.TransactionGeneratorScheduler;
import com.kafkalearning.producer.service.TransactionProducerService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

/**
 * REST Controller for manually sending transactions.
 * Random transaction creation is delegated to TransactionGeneratorScheduler.
 */
@RestController
@RequestMapping("/api/transactions")
@RequiredArgsConstructor
public class TransactionController {

    private final TransactionProducerService producerService;
    private final TransactionGeneratorScheduler generator;

    @PostMapping("/send")
    public ResponseEntity<Map<String, Object>> sendTransaction(@RequestBody Transaction transaction) {

        if (transaction.getId() == null) transaction.setId(UUID.randomUUID().toString());
        if (transaction.getTimestamp() == null) transaction.setTimestamp(LocalDateTime.now());

        producerService.sendTransaction(transaction);
        return ResponseEntity.ok(Map.of(
                "status", "sent",
                "transactionId", transaction.getId()
        ));
    }

    @PostMapping("/send-batch/{count}")
    public ResponseEntity<Map<String, Object>> sendBatch(@PathVariable int count) {

        for (int i = 0; i < count; i++) {
            producerService.sendTransaction(generator.createRandomTransaction());
        }
        return ResponseEntity.ok(Map.of(
                "status", "sent",
                "count", count
        ));
    }
}
