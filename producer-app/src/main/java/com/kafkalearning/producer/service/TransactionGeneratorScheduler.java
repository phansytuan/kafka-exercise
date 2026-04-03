package com.kafkalearning.producer.service;

import com.kafkalearning.producer.model.Transaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Generates & sends ~1200 transactions/min (one every 50ms).
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class TransactionGeneratorScheduler {

    private final TransactionProducerService producerService;
    private final Random random = new Random();
    private final AtomicLong totalSent = new AtomicLong(0);
    private final AtomicLong windowSent = new AtomicLong(0);

    private static final String[] USER_IDS = {
        "user_001", "user_002", "user_003", "user_004", "user_005",
        "user_006", "user_007", "user_008", "user_009", "user_010",
        "user_011", "user_012", "user_013", "user_014", "user_015",
        "user_016", "user_017", "user_018", "user_019", "user_020"
    };

    @Scheduled(fixedRate = 50)
    public void generateTransaction() {
        producerService.sendTransaction(createRandomTransaction());
        totalSent.incrementAndGet();
        windowSent.incrementAndGet();
    }

    @Scheduled(fixedRate = 60_000)
    public void logThroughput() {
        long windowCount = windowSent.getAndSet(0);
        log.info("=== Producer throughput: {} msg/min | Total sent: {} ===", windowCount, totalSent.get());
    }

    public Transaction createRandomTransaction() {

        return Transaction.builder()
                .id(UUID.randomUUID().toString())
                .timestamp(LocalDateTime.now())
                .userId(USER_IDS[random.nextInt(USER_IDS.length)])
                .amount(BigDecimal.valueOf(random.nextDouble() * 10000)
                        .setScale(2, RoundingMode.HALF_UP))
                .build();
    }
}
