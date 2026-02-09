import org.snp.model.PriceRecord;
import org.snp.service.LatestPriceService;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PriceServiceTest {

    LatestPriceService service = new LatestPriceService();

    @Test
    void dataInvisibleUntilBatchCompletes() {

        UUID batch = service.startBatch();

        service.uploadChunk(batch, "c1",
                List.of(new PriceRecord("A", Instant.now(), buildMap(100.0))));

        assertTrue(service.getLatestPrices(List.of("A")).isEmpty());

        service.completeBatch(batch);

        assertEquals(100.0,
                service.getLatestPrices(List.of("A")).get("A").payload().get("price"));
    }

    @Test
    void latestTimestampWins() {

        UUID batch = service.startBatch();

        service.uploadChunk(batch, "c1", List.of(
                new PriceRecord("A", Instant.parse("2024-01-01T00:00:00Z"), buildMap(100.0)),
                new PriceRecord("A", Instant.parse("2024-01-02T00:00:00Z"), buildMap(200.0))
        ));

        service.completeBatch(batch);

        assertEquals(200.0,
                service.getLatestPrices(List.of("A")).get("A").payload().get("price"));
    }

    @Test
    void cancelBatchDiscardsData() {

        UUID batch = service.startBatch();

        service.uploadChunk(batch, "c1",
                List.of(new PriceRecord("A", Instant.now(), buildMap(100.0))));

        service.cancelBatch(batch);

        assertTrue(service.getLatestPrices(List.of("A")).isEmpty());
    }

    @Test
    void chunkUploadIsIdempotent() {

        UUID batch = service.startBatch();

        var record = new PriceRecord("A", Instant.now(), buildMap(100.0));

        service.uploadChunk(batch, "c1", List.of(record));
        service.uploadChunk(batch, "c1", List.of(record)); // retry

        service.completeBatch(batch);

        assertEquals(100.0,
                service.getLatestPrices(List.of("A")).get("A").payload().get("price"));
    }

    @Test
    void parallelUploadsWork() throws Exception {

        UUID batch = service.startBatch();

        ExecutorService pool = Executors.newFixedThreadPool(4);

        for (int i = 0; i < 10; i++) {
            int idx = i;
            pool.submit(() ->
                    service.uploadChunk(batch, "c" + idx,
                            List.of(new PriceRecord("P" + idx, Instant.now(), buildMap(100.0))))
            );
        }

        pool.shutdown();
        pool.awaitTermination(2, TimeUnit.SECONDS);

        service.completeBatch(batch);

        Map<String, PriceRecord> result =
                service.getLatestPrices(List.of("P1", "P5"));

        assertEquals(2, result.size());
    }

    Map<String, Object> buildMap(double price) {
        return Map.of(
                "price", price,
                "currency", "USD",
                "bid", 152.30,
                "ask", 152.40,
                "volume", 1200345L
        );
    }

}
