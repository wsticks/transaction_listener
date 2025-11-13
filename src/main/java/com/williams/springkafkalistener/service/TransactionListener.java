package com.williams.springkafkalistener.service;

import com.williams.springkafkalistener.model.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Service
public class TransactionListener {

    private static final Logger log =
            LoggerFactory.getLogger(TransactionListener.class);

    @KafkaListener(
            topics = "transactions",
            groupId = "transaction-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(Transaction transaction,
                        @Header(KafkaHeaders.RECEIVED_KEY) String key,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset) {

        log.info("Received transaction: key={}, partition={}, offset={}, transaction={}",
                key, partition, offset, transaction);

        if (isValidTransaction(transaction)) {
            log.info("Valid transaction processed: {}", transaction.getId());
        } else {
            log.warn("Invalid transaction detected: {}", transaction);
            throw new RuntimeException("Transaction validation failed");
        }
    }

    private boolean isValidTransaction(Transaction transaction) {
        return transaction != null
                && isNotBlank(transaction.getId())
                && isNotBlank(transaction.getAccountNumber())
                && isValidTransactionType(transaction.getType())
                && transaction.getAmount() != null
                && transaction.getAmount().compareTo(BigDecimal.ZERO) > 0
                && transaction.getAmount().compareTo(new BigDecimal("1000000")) <= 0
                && transaction.getTimestamp() != null
                && !transaction.getTimestamp().isAfter(LocalDateTime.now());
    }

    private boolean isNotBlank(String value) {
        return value != null && !value.trim().isEmpty();
    }

    private boolean isValidTransactionType(String type) {
        return "DEBIT".equals(type) || "CREDIT".equals(type);
    }

    // Handle specific deserialization errors
    @KafkaListener(id = "errorHandler", topics = "transactions.DLT")
    public void handleDeserializationErrors(Message<?> message) {
        log.error("Deserialization error for message: headers={}, payload={}",
                message.getHeaders(), message.getPayload());
    }
}
