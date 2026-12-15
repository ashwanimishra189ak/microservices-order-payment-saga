package com.orderpayment.order.service;

import com.orderpayment.order.domain.ProcessedEvent;
import com.orderpayment.order.repository.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

/**
 * Ensures each Kafka eventId is processed at most once by recording it inside the service transaction.
 */
@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);

    private final ProcessedEventRepository processedEventRepository;

    public IdempotencyService(ProcessedEventRepository processedEventRepository) {
        this.processedEventRepository = processedEventRepository;
    }

    public boolean tryClaim(String eventId, String eventType, String orderId) {
        if (processedEventRepository.existsById(eventId)) {
            log.info("Duplicate event skipped idempotently: eventId={}, type={}, orderId={}", eventId, eventType, orderId);
            return false;
        }
        try {
            processedEventRepository.saveAndFlush(new ProcessedEvent(eventId, eventType, orderId));
            return true;
        } catch (DataIntegrityViolationException ex) {
            log.info("Concurrent duplicate event skipped idempotently: eventId={}, type={}, orderId={}", eventId, eventType, orderId);
            return false;
        }
    }
}
