/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.bookkeeper.bookie;

import io.netty.buffer.ByteBuf;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.CustomLog;
import org.apache.bookkeeper.bookie.storage.EntryLogScanner;
import org.apache.bookkeeper.bookie.storage.EntryLogger;
import org.apache.bookkeeper.conf.ServerConfiguration;

/**
 * This is the basic entry log compactor to compact entry logs.
 * The compaction is done by scanning the old entry log file, copy the active ledgers to the
 * current entry logger and remove the old entry log when the scan is over.
 *
 * <p>When {@code compactionUseLocationIndex} is enabled and the ledger storage exposes
 * an entry location index (see {@link CompactableLedgerStorage#getEntryLocationsInLog}),
 * the compaction is index-driven instead: the surviving entries are located through
 * the index and only those entries are read from the entry log, without walking the
 * headers of the dead entries.
 */
@CustomLog
public class EntryLogCompactor extends AbstractLogCompactor {

    final CompactionScannerFactory scannerFactory = new CompactionScannerFactory();
    final EntryLogger entryLogger;
    final CompactableLedgerStorage ledgerStorage;
    private final int maxOutstandingRequests;
    private final boolean useLocationIndex;

    // the index-driven compaction holds the locations of the surviving entries on the
    // heap until they are relocated: an entry log with more of them is left to the
    // scan-based compaction
    private final int maxLocationIndexEntries;

    // entry logs whose index accounting failed once: they are skipped for a
    // round so that the entry logs that can be reclaimed quickly are processed
    // first, and are compacted by the scan-based path on the next round
    private final Set<Long> deferredMismatchLogs = newBoundedLogSet();

    // entry logs that were above the index-completeness watermark once: they
    // are skipped for a round, the common case is that their location index
    // rows are committed by then and they go through the index path
    private final Set<Long> deferredNotIndexedLogs = newBoundedLogSet();

    public EntryLogCompactor(
            ServerConfiguration conf,
            EntryLogger entryLogger,
            CompactableLedgerStorage ledgerStorage,
            LogRemovalListener logRemover) {
        super(conf, logRemover);
        this.maxOutstandingRequests = conf.getCompactionMaxOutstandingRequests();
        this.useLocationIndex = conf.isCompactionUseLocationIndex();
        // clamped so that the lookup budget (cap + 1) cannot overflow, and so that
        // a negative setting behaves like 0: never use the index-driven compaction
        int configuredMaxEntries = conf.getCompactionLocationIndexMaxEntries();
        this.maxLocationIndexEntries = Math.max(0, Math.min(configuredMaxEntries, Integer.MAX_VALUE - 1));
        if (useLocationIndex && configuredMaxEntries < 0) {
            // the fallback log only shows the clamped cap ("more than 0 surviving
            // entries"): say what became of the setting. The value is part of the
            // message instead of an attribute, so that it is shown by every logging
            // backend and can be checked by the tests
            log.warn("compactionLocationIndexMaxEntries is " + configuredMaxEntries + ": a negative value behaves"
                    + " like 0, so every entry log with surviving entries is compacted by the scan-based"
                    + " compaction; set compactionUseLocationIndex to false to turn the index-driven compaction off");
        }
        this.entryLogger = entryLogger;
        this.ledgerStorage = ledgerStorage;
    }

    private static Set<Long> newBoundedLogSet() {
        return Collections.newSetFromMap(
                new LinkedHashMap<Long, Boolean>() {
                    @Override
                    protected boolean removeEldestEntry(Map.Entry<Long, Boolean> eldest) {
                        return size() > 10_000;
                    }
                });
    }

    @Override
    public boolean compact(EntryLogMetadata entryLogMeta) {
        if (useLocationIndex) {
            IndexCompactionOutcome outcome = compactUsingIndex(entryLogMeta);
            if (IndexCompactionOutcome.FALL_BACK != outcome) {
                return outcome == IndexCompactionOutcome.REMOVED;
            }
            // the index lookup is unavailable or inconsistent for this entry log:
            // fall back to the scan-based compaction below
        }
        try {
            entryLogger.scanEntryLog(entryLogMeta.getEntryLogId(),
                scannerFactory.newScanner(entryLogMeta));
            scannerFactory.flush();
            log.info().attr("entryLogId", entryLogMeta.getEntryLogId()).log("Removing entry log after compaction");
            logRemovalListener.removeEntryLog(entryLogMeta.getEntryLogId());
        } catch (LedgerDirsManager.NoWritableLedgerDirException nwlde) {
            log.warn().exception(nwlde).log("No writable ledger directory available, aborting compaction");
            return false;
        } catch (IOException ioe) {
            // if compact entry log throws IOException, we don't want to remove that
            // entry log. however, if some entries from that log have been re-added
            // to the entry log, and the offset updated, it's ok to flush that
            log.error().exception(ioe).log("Error compacting entry log. Log won't be deleted");
            return false;
        }
        return true;
    }

    /**
     * Index-driven compaction of a single entry log: the positions of the surviving
     * entries come from the entry location index (a filtered forward scan per
     * ledger, no entry log header walk), then only those entries are read and
     * relocated.
     *
     * <p>The locations of the surviving entries are held on the heap until they are
     * relocated, so an entry log with more surviving entries than
     * {@code compactionLocationIndexMaxEntries} is left to the scan-based compaction.
     *
     * <p>Only entry logs strictly below the storage index-completeness watermark
     * (see {@link CompactableLedgerStorage#getIndexCompleteLogId()}) are handled
     * here: the entries of fresher logs may not be committed in the index yet.
     *
     * <p>A byte-accounting check against the entry log metadata guards against index
     * inconsistencies: the sum of the relocated entry sizes must match the per-ledger
     * byte totals recorded in the entry log header. Ledgers deleted after the
     * metadata was built are exempted from the accounting instead of failing it.
     * On the first mismatch the entry log is deferred to the next compaction
     * round, so that the entry logs that compact cleanly are reclaimed first;
     * on the following round it falls back to the regular scan-based compaction.
     * On any lookup failure the entry log is left in place and the scan-based
     * compaction is used instead.
     *
     * @return the outcome of the attempt: the entry log was removed, it was left in
     *         place for the next round, or the scan-based compaction has to take over
     */
    private IndexCompactionOutcome compactUsingIndex(EntryLogMetadata entryLogMeta) {
        final long entryLogId = entryLogMeta.getEntryLogId();
        if (deferredMismatchLogs.contains(entryLogId)) {
            // deferred on a previous round after an accounting mismatch: use the
            // scan-based compaction directly, without repeating the index pass
            return IndexCompactionOutcome.FALL_BACK;
        }
        long indexCompleteLogId = ledgerStorage.getIndexCompleteLogId();
        if (indexCompleteLogId > 0 && entryLogId >= indexCompleteLogId) {
            if (deferredNotIndexedLogs.add(entryLogId)) {
                // the entry log may still be receiving entries from an in-flight
                // flush: skip it for one round, its location index rows are
                // committed by then in the common case
                log.info().attr("entryLogId", entryLogId)
                        .log("Entry log is not fully indexed yet, skipping it to the next compaction round");
                return IndexCompactionOutcome.NOT_COMPACTED;
            }
            log.info().attr("entryLogId", entryLogId)
                    .log("Entry log is still not fully indexed, using scan-based compaction");
            return IndexCompactionOutcome.FALL_BACK;
        }
        final List<EntryLocation> locations = new ArrayList<>();
        final boolean[] unsupported = { false };
        final boolean[] tooManyEntries = { false };
        final IOException[] lookupFailure = { null };
        // ledgers deleted after the entry log metadata was built: their index rows
        // are gone and their metadata bytes are stale, exempt them from accounting
        final Set<Long> exemptedDeletedLedgers = new HashSet<>();
        entryLogMeta.getLedgersMap().forEach((ledgerId, sizeInLog) -> {
            if (unsupported[0] || null != lookupFailure[0] || tooManyEntries[0]) {
                return;
            }
            try {
                // collect at most one location above the cap: reaching it means the
                // entry log is left to the scan-based compaction
                List<EntryLocation> ledgerLocations = ledgerStorage.getEntryLocationsInLog(ledgerId, entryLogId,
                        maxLocationIndexEntries + 1 - locations.size());
                if (null == ledgerLocations) {
                    unsupported[0] = true;
                    return;
                }
                if (ledgerLocations.isEmpty() && !ledgerStorage.ledgerExists(ledgerId)) {
                    log.debug().attr("ledgerId", ledgerId).attr("staleBytes", sizeInLog)
                            .attr("entryLogId", entryLogId)
                            .log("Ledger is deleted, skipping its stale bytes in entry log");
                    exemptedDeletedLedgers.add(ledgerId);
                    return;
                }
                locations.addAll(ledgerLocations);
                if (locations.size() > maxLocationIndexEntries) {
                    tooManyEntries[0] = true;
                }
            } catch (IOException e) {
                lookupFailure[0] = e;
            }
        });
        if (unsupported[0]) {
            log.info().attr("storage", ledgerStorage.getClass().getSimpleName()).attr("entryLogId", entryLogId)
                    .log("Entry location index not available on storage, using scan-based compaction for entry log");
            return IndexCompactionOutcome.FALL_BACK;
        }
        if (null != lookupFailure[0]) {
            log.warn().exception(lookupFailure[0]).attr("entryLogId", entryLogId)
                    .log("Failed to look up entry locations for entry log");
            return IndexCompactionOutcome.FALL_BACK;
        }
        if (tooManyEntries[0]) {
            // nothing has been relocated at this point: the scan-based compaction
            // handles the whole entry log
            log.info().attr("entryLogId", entryLogId).attr("maxLocationIndexEntries", maxLocationIndexEntries)
                    .log("Entry log has more surviving entries than the location index lookup handles,"
                            + " using scan-based compaction");
            return IndexCompactionOutcome.FALL_BACK;
        }

        if (entryLogMeta.getLedgersMap().isEmpty()) {
            // no surviving ledger per the entry log metadata: the log can be removed
            log.info().attr("entryLogId", entryLogId)
                    .log("No surviving entry is found in the index for entry log, removing entry log now");
            logRemovalListener.removeEntryLog(entryLogId);
            return IndexCompactionOutcome.REMOVED;
        }
        if (locations.isEmpty()) {
            if (exemptedDeletedLedgers.size() == entryLogMeta.getLedgersMap().size()) {
                // every ledger with entries in this log has been deleted: the
                // metadata bytes are stale bookkeeping, nothing to relocate
                log.info().attr("entryLogId", entryLogId)
                        .log("All ledgers with entries in entry log are deleted, removing entry log now");
                logRemovalListener.removeEntryLog(entryLogId);
                return IndexCompactionOutcome.REMOVED;
            }
            // the metadata accounts surviving bytes in this entry log but the index
            // returned no location: treat it as an index inconsistency and fall back
            // to the scan-based compaction instead of deleting the entry log
            log.warn().attr("entryLogId", entryLogId)
                    .log("Entry location index returned no location for the surviving ledgers of entry log,"
                            + " falling back to scan-based compaction");
            return IndexCompactionOutcome.FALL_BACK;
        }

        try {
            relocateEntries(entryLogMeta, locations, exemptedDeletedLedgers);
            deferredMismatchLogs.remove(entryLogId);
            deferredNotIndexedLogs.remove(entryLogId);
            log.info().attr("entryLogId", entryLogId).log("Removing entry log after index-driven compaction");
            logRemovalListener.removeEntryLog(entryLogId);
        } catch (IndexInconsistencyException e) {
            // a log deferred for a mismatch never gets this far (it returns at the
            // top of this method), so this is always the first mismatch: let this
            // round reclaim the entry logs that compact cleanly, the scan-based
            // fallback will handle this log on the next round
            deferredMismatchLogs.add(entryLogId);
            log.warn().attr("entryLogId", entryLogId).attr("reason", e.getMessage())
                    .log("Entry location index is inconsistent with the metadata of entry log,"
                            + " deferring it to the next compaction round");
            return IndexCompactionOutcome.NOT_COMPACTED;
        } catch (LedgerDirsManager.NoWritableLedgerDirException nwlde) {
            log.warn().exception(nwlde).log("No writable ledger directory available, aborting compaction");
            return IndexCompactionOutcome.NOT_COMPACTED;
        } catch (IOException ioe) {
            log.error().exception(ioe)
                    .log("Error compacting entry log through the location index. Log won't be deleted");
            return IndexCompactionOutcome.NOT_COMPACTED;
        }
        return IndexCompactionOutcome.REMOVED;
    }

    /**
     * Outcome of an index-driven compaction attempt, see {@link #compactUsingIndex}.
     */
    private enum IndexCompactionOutcome {
        /** The entry log was removed: compacted, or with nothing left to relocate. */
        REMOVED,
        /** Nothing was compacted: the entry log stays for the next round. */
        NOT_COMPACTED,
        /** The index cannot handle this entry log: the scan-based compaction takes over. */
        FALL_BACK
    }

    /**
     * Reads the surviving entries at their indexed locations, relocates them into
     * the current entry log and updates the location index, with the same
     * throttling/flushing semantics as the scan-based compaction.
     */
    private void relocateEntries(EntryLogMetadata entryLogMeta, List<EntryLocation> locations,
            Set<Long> exemptedDeletedLedgers)
            throws IOException {
        // read the entries in file offset order: the entries of a ledger are
        // interleaved with the other ledgers' entries in the entry log, and a
        // sequential read pattern lets the kernel readahead serve the lookups
        // of all the ledgers at once
        locations.sort((a, b) -> Long.compare(a.location, b.location));
        List<EntryLocation> offsets = new ArrayList<>();
        // per-ledger relocated bytes, to be checked against the entry log metadata
        Map<Long, Long> relocatedBytes = new HashMap<>();
        try {
            for (EntryLocation loc : locations) {
                // readEntry validates that the entry at the location really is
                // (ledger, entryId): a mismatch throws IOException
                ByteBuf entry = entryLogger.readEntry(loc.ledger, loc.entry, loc.location);
                try {
                    throttler.acquire(entry.readableBytes());
                    if (offsets.size() > maxOutstandingRequests) {
                        flush(offsets);
                    }
                    long newOffset = entryLogger.addEntry(loc.ledger, entry);
                    offsets.add(new EntryLocation(loc.ledger, loc.entry, newOffset));
                    relocatedBytes.merge(loc.ledger, (long) entry.readableBytes() + 4L, Long::sum);
                } finally {
                    entry.release();
                }
            }

            final int[] mismatchCount = { 0 };
            List<String> mismatchDetails = new ArrayList<>();
            entryLogMeta.getLedgersMap().forEach((ledgerId, expectedBytes) -> {
                if (exemptedDeletedLedgers.contains(ledgerId)) {
                    // deleted ledger, its metadata bytes are stale bookkeeping
                    return;
                }
                long actualBytes = relocatedBytes.getOrDefault(ledgerId, 0L);
                if (actualBytes != expectedBytes) {
                    if (0 == actualBytes) {
                        // second chance: the ledger may have been deleted after
                        // the lookup (deleteLedger removes the index rows before
                        // the ledger itself): its metadata bytes are then stale
                        // bookkeeping as well
                        try {
                            if (!ledgerStorage.ledgerExists(ledgerId)) {
                                exemptedDeletedLedgers.add(ledgerId);
                                return;
                            }
                        } catch (IOException e) {
                            // cannot tell: keep it as a mismatch
                        }
                    }
                    mismatchCount[0]++;
                    if (mismatchDetails.size() < 5) {
                        mismatchDetails.add(ledgerId + ": relocated " + actualBytes
                                + " bytes, metadata records " + expectedBytes);
                    }
                }
            });
            if (mismatchCount[0] > 0) {
                log.warn().attr("entryLogId", entryLogMeta.getEntryLogId())
                        .attr("mismatchedLedgers", mismatchCount[0])
                        .attr("accountedLedgers",
                                entryLogMeta.getLedgersMap().size() - exemptedDeletedLedgers.size())
                        .attr("exemptedDeletedLedgers", exemptedDeletedLedgers.size())
                        .attr("firstMismatches", String.join("; ", mismatchDetails))
                        .log("Entry location index mismatch: accounted ledgers do not match the metadata,"
                                + " falling back to scan-based compaction");
                throw new IndexInconsistencyException(entryLogMeta.getEntryLogId());
            }
        } finally {
            // the entries already relocated point to valid new locations regardless
            // of the accounting outcome: flush them to keep the index consistent
            flush(offsets);
        }
    }

    private void flush(List<EntryLocation> offsets) throws IOException {
        if (offsets.isEmpty()) {
            log.debug("Skipping entry log flushing, as there are no offset!");
            return;
        }
        try {
            entryLogger.flush();
            ledgerStorage.updateEntriesLocations(offsets);
            ledgerStorage.flushEntriesLocationsIndex();
        } finally {
            offsets.clear();
        }
    }

    /**
     * Signals that the entry location index does not account for all the surviving
     * entries of an entry log: the scan-based compaction must be used instead.
     */
    private static class IndexInconsistencyException extends IOException {
        private static final long serialVersionUID = 1L;

        IndexInconsistencyException(long entryLogId) {
            super("location index does not match the metadata of entry log " + entryLogId);
        }
    }

    /**
     * A scanner wrapper to check whether a ledger is alive in an entry log file.
     */
    class CompactionScannerFactory {
        List<EntryLocation> offsets = new ArrayList<EntryLocation>();

        EntryLogScanner newScanner(final EntryLogMetadata meta) {

            return new EntryLogScanner() {
                @Override
                public boolean accept(long ledgerId) {
                    return meta.containsLedger(ledgerId);
                }

                @Override
                public void process(final long ledgerId, long offset, ByteBuf entry) throws IOException {
                    long entryId = entry.getLong(entry.readerIndex() + 8);

                    if (useLocationIndex) {
                        long row = ledgerStorage.getEntryLocation(ledgerId, entryId);
                        if (row > 0 && (row >> 32L) != meta.getEntryLogId()) {
                            // the live copy of this entry already moved to
                            // another entry log (relocated by a previous
                            // compaction round): the physical copy found here
                            // is unreferenced, relocating it again would leave
                            // a new unreferenced copy behind
                            return;
                        }
                    }

                    throttler.acquire(entry.readableBytes());

                    if (offsets.size() > maxOutstandingRequests) {
                        flush();
                    }

                    long newoffset = entryLogger.addEntry(ledgerId, entry);
                    offsets.add(new EntryLocation(ledgerId, entryId, newoffset));

                }
            };
        }

        void flush() throws IOException {
            if (offsets.isEmpty()) {
                log.debug("Skipping entry log flushing, as there are no offset!");
                return;
            }

            // Before updating the index, we want to wait until all the compacted entries are flushed into the
            // entryLog
            try {
                entryLogger.flush();
                ledgerStorage.updateEntriesLocations(offsets);
                ledgerStorage.flushEntriesLocationsIndex();
            } finally {
                offsets.clear();
            }
        }
    }
}
