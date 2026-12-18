package com.kinetix.controller;

import com.kinetix.service.ClickHouseNativeWriter;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/v1/analytics")
public class AnalyticsController {

    private final ClickHouseNativeWriter clickHouseWriter;

    public AnalyticsController(ClickHouseNativeWriter clickHouseWriter) {
        this.clickHouseWriter = clickHouseWriter;
    }

    @GetMapping("/throughput")
    public ResponseEntity<Map<String, Object>> getIngestionThroughput() {
        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("timestamp", Instant.now().toString());
        metrics.putAll(clickHouseWriter.queryIngestionSummary());
        return ResponseEntity.ok(metrics);
    }

    @GetMapping("/threat-summary")
    public ResponseEntity<Map<String, Object>> getThreatSummary() {
        return ResponseEntity.ok(Map.of(
                "period", "24h",
                "event_types", clickHouseWriter.queryThreatSummary()
        ));
    }
}
