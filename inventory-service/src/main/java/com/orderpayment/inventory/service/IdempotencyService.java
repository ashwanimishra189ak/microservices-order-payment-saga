package com.orderpayment.inventory.service;

import com.orderpayment.inventory.domain.ProcessedEvent;
import com.orderpayment.inventory.repository.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);

    private final ProcessedEventRepository processedEventRepository;

    public IdempotencyService(ProcessedEventRepository processedEventRepository) {
        this.processedEventRepository = processedEventRepository;
    }

    public boolean tryClaim(String eventId, String eventType, String orderId) {
        if (processedEventRepository.existsById(eventId)) {
            log.info("Duplicate inventory command skipped idempotently: eventId={}, type={}, orderId={}",
                    eventId, eventType, orderId);
            return false;
        }
        try {
            processedEventRepository.saveAndFlush(new ProcessedEvent(eventId, eventType, orderId));
            return true;
        } catch (DataIntegrityViolationException ex) {
            log.info("Concurrent duplicate inventory command skipped idempotently: eventId={}, type={}, orderId={}",
                    eventId, eventType, orderId);
            return false;
        }
    }
}
