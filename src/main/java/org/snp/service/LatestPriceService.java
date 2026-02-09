package org.snp.service;

import org.snp.model.PriceRecord;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;


public class LatestPriceService {

    /**
     * Immutable snapshot visible to consumers.
     * Swapped atomically after each completed batch.
     */
    private final AtomicReference<Map<String, PriceRecord>> liveSnapshot =
            new AtomicReference<>(Map.of());

    /**
     * Active batches currently uploading.
     */
    private final ConcurrentHashMap<UUID, BatchContext> batches =
            new ConcurrentHashMap<>();


    /**
     * Serialize commits to ensure atomic publish.
     */
    private final Object commitLock = new Object();


    /**
     * Start a new upload batch.
     */
    public UUID startBatch() {
        UUID id = UUID.randomUUID();
        batches.put(id, new BatchContext());
        return id;
    }

    /**
     * Upload a chunk (can be called in parallel).
     * Idempotent via chunkId.
     */
    public void uploadChunk(UUID batchId, String chunkId, List<PriceRecord> prices) {

        BatchContext ctx = getBatch(batchId);

        if (!ctx.processedChunks.add(chunkId)) {
            return; // idempotent retry
        }

        if (ctx.closed.get()) {
            throw new IllegalStateException("Batch already closed");
        }

        for (PriceRecord r : prices) {
            ctx.staging.merge(
                    r.id(),
                    r,
                    this::latest
            );
        }
    }

    /**
     * Atomically publish entire batch.
     */
    public void completeBatch(UUID batchId) {

        BatchContext ctx = getBatch(batchId);

        synchronized (commitLock) {

            if (!ctx.closed.compareAndSet(false, true)) {
                throw new IllegalStateException("Batch already closed");
            }

            Map<String, PriceRecord> current = liveSnapshot.get();

            // copy-on-write snapshot
            Map<String, PriceRecord> next = new HashMap<>(current);

            ctx.staging.forEach((id, price) ->
                    next.merge(id, price, this::latest)
            );

            liveSnapshot.set(Collections.unmodifiableMap(next));

            batches.remove(batchId);
        }
    }


    /**
     * Discard a batch completely.
     */
    public void cancelBatch(UUID batchId) {
        BatchContext ctx = getBatch(batchId);
        ctx.closed.set(true);
        batches.remove(batchId);
    }


    /**
     * Returns latest prices for given ids.
     * Always reads from immutable snapshot.
     */
    public Map<String, PriceRecord> getLatestPrices(List<String> ids) {

        Map<String, PriceRecord> snapshot = liveSnapshot.get();

        return ids.stream()
                .filter(snapshot::containsKey)
                .collect(Collectors.toMap(id -> id, snapshot::get));
    }


    // HELPERS
    private BatchContext getBatch(UUID id) {
        BatchContext ctx = batches.get(id);
        if (ctx == null) {
            throw new IllegalArgumentException("Invalid batch id");
        }
        return ctx;
    }

    /**
     * Returns the record with latest asOf.
     */
    private PriceRecord latest(PriceRecord a, PriceRecord b) {
        return a.asOf().isAfter(b.asOf()) ? a : b;
    }

    /**
     * Per-batch staging context.
     */
    private static class BatchContext {
        final ConcurrentHashMap<String, PriceRecord> staging = new ConcurrentHashMap<>();
        final Set<String> processedChunks = ConcurrentHashMap.newKeySet();
        final AtomicBoolean closed = new AtomicBoolean(false);
    }

}
