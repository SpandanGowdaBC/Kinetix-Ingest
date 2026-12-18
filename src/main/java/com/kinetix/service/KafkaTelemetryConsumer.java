package com.kinetix.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kinetix.model.IngestionEvent;
import com.kinetix.pattern.EventProcessorFactory;
import com.kinetix.pattern.RiskAnalysisStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;

@Service
public class KafkaTelemetryConsumer {

    private static final Logger log = LoggerFactory.getLogger(KafkaTelemetryConsumer.class);

    private final ClickHouseNativeWriter clickHouseWriter;
    private final EventProcessorFactory processorFactory;
    private final ObjectMapper objectMapper;
    private final ConcurrentLinkedQueue<IngestionEvent> eventBuffer = new ConcurrentLinkedQueue<>();

    @Value("${kinetix.ingestion.batch-size:1000}")
    private int batchSize = 1000;

    public KafkaTelemetryConsumer(ClickHouseNativeWriter clickHouseWriter,
                                  EventProcessorFactory processorFactory,
                                  ObjectMapper objectMapper) {
        this.clickHouseWriter = clickHouseWriter;
        this.processorFactory = processorFactory;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
        topics = "${kinetix.ingestion.topic-name:kinetix.risk.events}",
        groupId = "${spring.kafka.consumer.group-id:kinetix-ingest-group}"
    )
    public void onKafkaMessage(String message) {
        try {
            IngestionEvent event = objectMapper.readValue(message, IngestionEvent.class);
            processTelemetryEvent(event);
        } catch (Exception e) {
            log.error("[Kafka Consumer Error] Failed to process message", e);
            throw new IllegalStateException("Failed to process Kafka telemetry event", e);
        }
    }

    public void processTelemetryEvent(IngestionEvent event) {
        if (event == null) {
            throw new IllegalArgumentException("event must not be null");
        }
        if (event.getTenantId() == null || event.getTenantId().isBlank()) {
            throw new IllegalArgumentException("tenantId must not be blank");
        }
        if (event.getEventType() == null || event.getEventType().isBlank()) {
            throw new IllegalArgumentException("eventType must not be blank");
        }
        if (event.getEventId() == null || event.getEventId().isBlank()) {
            event.setEventId("evt_" + UUID.randomUUID().toString().substring(0, 8));
        }
        if (event.getTimestamp() <= 0) {
            event.setTimestamp(System.currentTimeMillis());
        }

        RiskAnalysisStrategy strategy = processorFactory.getStrategy(event.getTenantId());
        event.setRiskScore(strategy.calculateRisk(event));
        eventBuffer.add(event);

        if (eventBuffer.size() >= batchSize) {
            flushBatch();
        }
    }

    @Scheduled(fixedDelayString = "${kinetix.ingestion.flush-interval-ms:500}")
    public synchronized void scheduledFlush() {
        if (!eventBuffer.isEmpty()) {
            flushBatch();
        }
    }

    public synchronized int flushBatch() {
        if (eventBuffer.isEmpty()) {
            return 0;
        }

        List<IngestionEvent> batchToInsert = new ArrayList<>();
        IngestionEvent event;
        while (batchToInsert.size() < batchSize && (event = eventBuffer.poll()) != null) {
            batchToInsert.add(event);
        }

        if (batchToInsert.isEmpty()) {
            return 0;
        }

        try {
            clickHouseWriter.batchInsertEvents(batchToInsert);
            log.info("[Kafka Batch Flush] Inserted batch of {} events into ClickHouse", batchToInsert.size());
            return batchToInsert.size();
        } catch (RuntimeException e) {
            batchToInsert.forEach(eventBuffer::add);
            log.error("[Kafka Batch Flush] ClickHouse write failed; re-queued {} events", batchToInsert.size(), e);
            throw e;
        }
    }

    public int getBufferSize() {
        return eventBuffer.size();
    }

    public void setBatchSize(int batchSize) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be greater than zero");
        }
        this.batchSize = batchSize;
    }
}
