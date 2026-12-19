package com.kinetix.service;

import com.kinetix.model.IngestionEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class ClickHouseNativeWriterTest {

    private NamedParameterJdbcTemplate namedJdbcTemplate;
    private ClickHouseNativeWriter writer;

    @BeforeEach
    public void setUp() {
        namedJdbcTemplate = mock(NamedParameterJdbcTemplate.class);
        writer = new ClickHouseNativeWriter(namedJdbcTemplate);
    }

    @Test
    @DisplayName("Should execute batch insert")
    public void testBatchInsertEvents() {
        IngestionEvent event = IngestionEvent.builder()
                .eventId("evt_101").tenantId("tenant-01").eventType("AUTH_LOGIN")
                .sourceIp("10.0.0.1").riskScore(0.05).timestamp(System.currentTimeMillis()).build();

        writer.batchInsertEvents(List.of(event));
        verify(namedJdbcTemplate).batchUpdate(any(String.class), any(MapSqlParameterSource[].class));
    }

    @Test
    @DisplayName("Should propagate database failures instead of reporting false success")
    public void testBatchInsertFailurePropagates() {
        when(namedJdbcTemplate.batchUpdate(any(String.class), any(MapSqlParameterSource[].class)))
                .thenThrow(new RuntimeException("Connection refused"));

        IngestionEvent event = IngestionEvent.builder()
                .eventId("evt_101").tenantId("tenant-01").eventType("AUTH_LOGIN")
                .sourceIp("10.0.0.1").timestamp(System.currentTimeMillis()).build();

        assertThrows(RuntimeException.class, () -> writer.batchInsertEvents(List.of(event)));
    }

    @Test
    public void testQueryRiskAggregations() {
        when(namedJdbcTemplate.queryForList(any(String.class), any(Map.class)))
                .thenReturn(List.of(Map.of("event_type", "AUTH_LOGIN", "total_count", 150L, "avg_risk", 0.12)));

        List<Map<String, Object>> result = writer.queryRiskAggregations("tenant-01");
        assertEquals("AUTH_LOGIN", result.get(0).get("event_type"));
    }

    @Test
    public void testQueryIngestionSummaryUsesMillisecondCutoff() {
        when(namedJdbcTemplate.queryForMap(any(String.class), any(Map.class)))
                .thenReturn(Map.of("total_events", 25L, "events_last_24h", 10L, "average_risk_score", 0.4, "active_tenants", 3L));

        Map<String, Object> result = writer.queryIngestionSummary();

        assertEquals(25L, result.get("total_events"));
        assertEquals(3L, result.get("active_tenants"));
        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(namedJdbcTemplate).queryForMap(sql.capture(), any(Map.class));
        assertTrue(sql.getValue().contains("toUnixTimestamp(now() - INTERVAL 24 HOUR) * 1000"));
        assertFalse(sql.getValue().contains("toUnixTimestamp64Milli"));
    }

    @Test
    public void testThreatSummaryUsesMillisecondCutoff() {
        when(namedJdbcTemplate.queryForList(any(String.class), any(Map.class))).thenReturn(List.of());

        writer.queryThreatSummary();

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(namedJdbcTemplate).queryForList(sql.capture(), any(Map.class));
        assertTrue(sql.getValue().contains("toUnixTimestamp(now() - INTERVAL 24 HOUR) * 1000"));
    }
}
