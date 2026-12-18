package com.kinetix.controller;

import com.kinetix.model.IngestionEvent;
import com.kinetix.service.KafkaTelemetryConsumer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/ingest")
public class IngestionController {

    private final KafkaTelemetryConsumer telemetryConsumer;

    public IngestionController(KafkaTelemetryConsumer telemetryConsumer) {
        this.telemetryConsumer = telemetryConsumer;
    }

    @PostMapping("/events")
    public ResponseEntity<Map<String, Object>> ingestEvents(@RequestBody List<IngestionEvent> events) {
        if (events == null || events.isEmpty()) {
            return ResponseEntity.badRequest().body(Map.of(
                    "status", "REJECTED",
                    "message", "At least one event is required"
            ));
        }

        events.forEach(telemetryConsumer::processTelemetryEvent);

        return ResponseEntity.accepted().body(Map.of(
                "status", "ACCEPTED",
                "accepted_count", events.size(),
                "buffered_events", telemetryConsumer.getBufferSize(),
                "timestamp", System.currentTimeMillis()
        ));
    }
}
