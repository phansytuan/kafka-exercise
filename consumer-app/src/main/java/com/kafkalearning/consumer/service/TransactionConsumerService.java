package com.kafkalearning.consumer.service;

import com.kafkalearning.consumer.entity.TransactionEntity;
import com.kafkalearning.consumer.model.TransactionMessage;
import com.kafkalearning.consumer.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka Consumer that listens to the `transaction_logs` topic.
 * Kafka's built-in concurrency (3 threads, 1 per partition) handles parallelism.
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionConsumerService {

    private final TransactionRepository transactionRepository;

    private final AtomicLong totalConsumed = new AtomicLong(0); // → đếm tổng số message đã xử lý từ lúc app chạy
    private final AtomicLong windowConsumed = new AtomicLong(0); // → đếm số message trong 1 khoảng thời gian (VD: 60s)

    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "${spring.kafka.consumer.group-id}",
            concurrency = "3"
    )
    public void consume(
            @Payload TransactionMessage message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        totalConsumed.incrementAndGet(); // ++
        windowConsumed.incrementAndGet();

        TransactionEntity entity = TransactionEntity.builder()
                .transactionId(message.getId())
                .timestamp(message.getTimestamp())
                .userId(message.getUserId())
                .amount(message.getAmount())
                .processedAt(LocalDateTime.now())
                .processedByThread(Thread.currentThread().getName())
                .build();

        transactionRepository.save(entity);
        log.debug("Saved transaction [{}] from partition [{}] offset [{}] by thread [{}]",
                message.getId(), partition, offset, Thread.currentThread().getName());
    }

    @Scheduled(fixedRate = 60_000)
    public void logThroughput() {
        long windowCount = windowConsumed.getAndSet(0);
        log.info("=== Consumer throughput: {} msg/min | Total consumed: {} ===", windowCount, totalConsumed.get());
    }
}
