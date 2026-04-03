package com.kafkalearning.consumer.repository;

import com.kafkalearning.consumer.entity.TransactionEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface TransactionRepository extends JpaRepository<TransactionEntity, String> {

    long countByUserId(String userId);
}
