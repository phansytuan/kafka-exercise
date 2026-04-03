package com.kafkalearning.producer.service;

import com.kafkalearning.producer.model.Transaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionProducerService {

    private final KafkaTemplate<String, Transaction> kafkaTemplate;

    @Value("${app.kafka.topic}")
    private String topicName;

    public void sendTransaction(Transaction transaction) {

        CompletableFuture<SendResult<String, Transaction>> future =
                kafkaTemplate.send(topicName, transaction.getUserId(), transaction);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to send transaction [{}]: {}", transaction.getId(), ex.getMessage());
            } else {
                log.debug("Sent transaction [{}] to partition [{}] offset [{}]",
                        transaction.getId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }
}
