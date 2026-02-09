package org.snp.model;

import java.time.Instant;
import java.util.Map;

public record PriceRecord(
        // instrument id
        String id,
        Instant asOf,
        Map<String, Object> payload

) {
}