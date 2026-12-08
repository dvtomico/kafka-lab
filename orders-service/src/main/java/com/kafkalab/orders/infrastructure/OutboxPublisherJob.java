package com.kafkalab.orders.infrastructure;

import com.kafkalab.orders.application.DispatchOutbox;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
class OutboxPublisherJob {
    private final DispatchOutbox dispatchOutbox;
    private final TransactionTemplate transactions;

    OutboxPublisherJob(DispatchOutbox dispatchOutbox, TransactionTemplate transactions) {
        this.dispatchOutbox = dispatchOutbox;
        this.transactions = transactions;
    }

    @Scheduled(fixedDelayString = "${orders.outbox.poll-delay:500ms}")
    void publishPendingEvent() {
        transactions.executeWithoutResult(status -> dispatchOutbox.dispatchNext());
    }
}
