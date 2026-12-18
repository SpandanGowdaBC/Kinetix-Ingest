package com.kinetix.service;

import com.kinetix.model.IngestionEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

@Service
public class ClickHouseNativeWriter {

    private static final Logger log = LoggerFactory.getLogger(ClickHouseNativeWriter.class);
    private final NamedParameterJdbcTemplate namedJdbcTemplate;

    public ClickHouseNativeWriter(NamedParameterJdbcTemplate namedJdbcTemplate) {
        this.namedJdbcTemplate = namedJdbcTemplate;
    }

    public void batchInsertEvents(List<IngestionEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }

        String sql = "INSERT INTO kinetix_db.risk_events " +
                     "(event_id, tenant_id, event_type, source_ip, risk_score, created_timestamp) " +
                     "VALUES (:eventId, :tenantId, :eventType, :sourceIp, :riskScore, :timestamp)";

        MapSqlParameterSource[] batchParams = events.stream()
                .map(event -> new MapSqlParameterSource()
                        .addValue("eventId", event.getEventId())
                        .addValue("tenantId", event.getTenantId())
                        .addValue("eventType", event.getEventType())
                        .addValue("sourceIp", event.getSourceIp())
                        .addValue("riskScore", event.getRiskScore())
                        .addValue("timestamp", event.getTimestamp()))
                .toArray(MapSqlParameterSource[]::new);

        namedJdbcTemplate.batchUpdate(sql, batchParams);
        log.info("[ClickHouse] Successfully batch-inserted {} records", events.size());
    }

    public List<Map<String, Object>> queryRiskAggregations(String tenantId) {
        String sql = "SELECT event_type, count() AS total_count, avg(risk_score) AS avg_risk " +
                     "FROM kinetix_db.risk_events " +
                     "WHERE tenant_id = :tenantId " +
                     "GROUP BY event_type ORDER BY total_count DESC LIMIT 10";

        return namedJdbcTemplate.queryForList(sql, Map.of("tenantId", tenantId));
    }

    public Map<String, Object> queryIngestionSummary() {
        String sql = "SELECT " +
                "count() AS total_events, " +
                "countIf(created_timestamp >= toUnixTimestamp64Milli(now() - INTERVAL 24 HOUR)) AS events_last_24h, " +
                "avg(risk_score) AS average_risk_score, " +
                "uniqExact(tenant_id) AS active_tenants " +
                "FROM kinetix_db.risk_events";

        return namedJdbcTemplate.queryForMap(sql, Map.of());
    }

    public List<Map<String, Object>> queryThreatSummary() {
        String sql = "SELECT event_type, count() AS total_count, avg(risk_score) AS avg_risk " +
                "FROM kinetix_db.risk_events " +
                "WHERE created_timestamp >= toUnixTimestamp64Milli(now() - INTERVAL 24 HOUR) " +
                "GROUP BY event_type ORDER BY avg_risk DESC, total_count DESC LIMIT 10";

        return namedJdbcTemplate.queryForList(sql, Map.of());
    }
}
