/*
 *
 * Licensed to the Apache Software Foundation (ASF) (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */
package org.apache.bookkeeper.bookie;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.util.DiskChecker;
import org.apache.bookkeeper.util.IOUtils;
import org.apache.bookkeeper.util.LoggerOutput;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.slf4j.event.Level;
import org.slf4j.event.LoggingEvent;

/**
 * Tests for the index-driven compaction of {@link EntryLogCompactor} with
 * {@code compactionUseLocationIndex} enabled.
 */
public class EntryLogCompactorIndexTest {
    private File rootDir;
    private File curDir;
    private ServerConfiguration conf;
    private LedgerDirsManager dirsMgr;
    private final List<File> tempDirs = new ArrayList<>();

    @RegisterExtension
    public LoggerOutput loggerOutput = new LoggerOutput();

    @BeforeEach
    public void setUp() throws Exception {
        this.rootDir = IOUtils.createTempDir("bkIndexCompactionTest", ".dir");
        tempDirs.add(rootDir);
        this.curDir = BookieImpl.getCurrentDirectory(rootDir);
        BookieImpl.checkDirectoryStructure(curDir);
        this.conf = TestBKConfiguration.newServerConfiguration();
        this.conf.setCompactionUseLocationIndex(true);
        this.dirsMgr = new LedgerDirsManager(
            conf, new File[] { rootDir },
            new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold()));
    }

    @AfterEach
    public void tearDown() throws Exception {
        for (File dir : tempDirs) {
            FileUtils.deleteDirectory(dir);
        }
        tempDirs.clear();
    }

    private static ByteBuf generateEntry(long ledgerId, long entryId) {
        byte[] data = ("ledger-" + ledgerId + "-" + entryId).getBytes(StandardCharsets.UTF_8);
        ByteBuf bb = Unpooled.buffer(8 + 8 + data.length);
        bb.writeLong(ledgerId);
        bb.writeLong(entryId);
        bb.writeBytes(data);
        return bb;
    }

    private static String entryPayload(long ledgerId, long entryId) {
        return "ledger-" + ledgerId + "-" + entryId;
    }

    /**
     * Writes interleaved entries of two ledgers into several entry logs, keeping the
     * locations assigned by the entry logger (as the entry location index would).
     */
    private Map<Long, List<EntryLocation>> writeEntries(long survivorLedger, long deletedLedger,
            int entriesPerLedger, int numLogs) throws Exception {
        return writeEntries(entriesPerLedger, numLogs, survivorLedger, deletedLedger);
    }

    /**
     * Writes interleaved entries of the given ledgers into several entry logs, keeping
     * the locations assigned by the entry logger (as the entry location index would).
     * The entry ids of a ledger start at 0 in the first log, at 100 in the second one.
     */
    private Map<Long, List<EntryLocation>> writeEntries(int entriesPerLedger, int numLogs,
            long... ledgerIds) throws Exception {
        Map<Long, List<EntryLocation>> locations = new HashMap<>();
        for (int log = 0; log < numLogs; log++) {
            DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
            for (int i = 0; i < entriesPerLedger; i++) {
                for (long ledgerId : ledgerIds) {
                    long entryId = log * 100L + i;
                    long location = logger.addEntry(ledgerId,
                            generateEntry(ledgerId, entryId).nioBuffer());
                    locations.computeIfAbsent(ledgerId, k -> new ArrayList<>())
                            .add(new EntryLocation(ledgerId, entryId, location));
                }
            }
            logger.flush();
            logger.close();
        }
        return locations;
    }

    /**
     * Asserts that every entry 0 to {@code entriesPerLedger - 1} of the given ledgers,
     * as written by {@link #writeEntries(int, int, long...)} into a single entry log,
     * has been relocated exactly once and is readable at its new location.
     */
    private void assertRelocatedOnceAndReadable(DefaultEntryLogger logger, long[] ledgers,
            int entriesPerLedger, List<List<EntryLocation>> relocations) throws Exception {
        Map<String, EntryLocation> relocated = new HashMap<>();
        for (List<EntryLocation> batch : relocations) {
            for (EntryLocation location : batch) {
                assertNull(relocated.put(location.ledger + "@" + location.entry, location),
                        "entry relocated more than once: " + location.ledger + "@" + location.entry);
            }
        }
        assertEquals(ledgers.length * entriesPerLedger, relocated.size());

        for (long ledgerId : ledgers) {
            for (int entryId = 0; entryId < entriesPerLedger; entryId++) {
                EntryLocation location = relocated.get(ledgerId + "@" + entryId);
                ByteBuf entry = logger.readEntry(ledgerId, entryId, location.location);
                try {
                    assertEquals(entryPayload(ledgerId, entryId), payloadOf(entry));
                } finally {
                    entry.release();
                }
            }
        }
    }

    private static String payloadOf(ByteBuf entry) {
        // skip the ledger id and the entry id
        entry.skipBytes(16);
        byte[] data = new byte[entry.readableBytes()];
        entry.readBytes(data);
        return new String(data, StandardCharsets.UTF_8);
    }

    private List<EntryLogMetadata> collectMetas(DefaultEntryLogger logger, long deletedLedger) throws Exception {
        List<EntryLogMetadata> metas = new ArrayList<>();
        for (Long logId : logger.getFlushedLogIds()) {
            EntryLogMetadata meta = logger.getEntryLogMetadata(logId, null);
            if (meta.isEmpty()) {
                continue;
            }
            meta.removeLedgerIf(l -> l == deletedLedger);
            metas.add(meta);
        }
        return metas;
    }

    private CompactableLedgerStorage mockStorage(Map<Long, List<EntryLocation>> locations,
            List<List<EntryLocation>> relocations) throws Exception {
        CompactableLedgerStorage storage = mock(CompactableLedgerStorage.class);
        when(storage.getIndexCompleteLogId()).thenReturn(Long.MAX_VALUE);
        when(storage.ledgerExists(anyLong())).thenReturn(true);
        // stateful index view: the relocations of the compaction update the
        // rows, like the real entry location index does
        Map<Long, TreeMap<Long, Long>> index = new HashMap<>();
        locations.forEach((ledgerId, locs) -> {
            TreeMap<Long, Long> rows = new TreeMap<>();
            locs.forEach(loc -> rows.put(loc.entry, loc.location));
            index.put(ledgerId, rows);
        });
        when(storage.getEntryLocationsInLog(anyLong(), anyLong(), anyInt())).thenAnswer(inv -> {
            long ledgerId = inv.getArgument(0);
            long logId = inv.getArgument(1);
            int maxLocations = inv.getArgument(2);
            TreeMap<Long, Long> rows = index.get(ledgerId);
            if (null == rows) {
                return null;
            }
            // like the real storage, the lookup stops once maxLocations entries are collected
            List<EntryLocation> inLog = new ArrayList<>();
            for (Map.Entry<Long, Long> row : rows.entrySet()) {
                if (inLog.size() >= maxLocations) {
                    break;
                }
                if ((row.getValue() >> 32L) == logId) {
                    inLog.add(new EntryLocation(ledgerId, row.getKey(), row.getValue()));
                }
            }
            return inLog;
        });
        when(storage.getEntryLocation(anyLong(), anyLong())).thenAnswer(inv -> {
            TreeMap<Long, Long> rows = index.get((Long) inv.getArgument(0));
            if (null == rows) {
                return 0L;
            }
            Long location = rows.get((Long) inv.getArgument(1));
            return null == location ? 0L : location;
        });
        doAnswer(inv -> {
            List<EntryLocation> updates = inv.getArgument(0);
            relocations.add(new ArrayList<>(updates));
            updates.forEach(loc -> index
                    .computeIfAbsent(loc.ledger, k -> new TreeMap<>())
                    .put(loc.entry, loc.location));
            return null;
        }).when(storage).updateEntriesLocations(anyList());
        doAnswer(inv -> null).when(storage).flushEntriesLocationsIndex();
        return storage;
    }

    /**
     * The index-driven compaction relocates exactly the surviving entries, reading
     * them from their indexed locations, and removes the entry log without any
     * header scan.
     */
    @Test
    public void testIndexDrivenCompactionRelocatesSurvivingEntries() throws Exception {
        final long survivorLedger = 1L;
        final long deletedLedger = 2L;
        Map<Long, List<EntryLocation>> locations = writeEntries(survivorLedger, deletedLedger, 20, 2);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetas(logger, deletedLedger);
        assertEquals(2, metas.size());

        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(locations, relocations);
        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logId -> {
                    removedLogs.add(logId);
                    logger.removeEntryLog(logId);
                });

        for (EntryLogMetadata meta : metas) {
            assertTrue(compactor.compact(meta));
        }

        assertEquals(metas.size(), removedLogs.size());
        for (Long logId : removedLogs) {
            assertFalse(new File(curDir, Long.toHexString(logId) + ".log").exists(),
                    "compacted log should be deleted: " + logId);
        }

        // the index-driven path must not walk the entry log headers
        verify(spiedLogger, times(0)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());

        // exactly the surviving entries have been relocated and remain readable
        Map<Long, Long> newLocations = new HashMap<>();
        for (List<EntryLocation> batch : relocations) {
            for (EntryLocation loc : batch) {
                assertEquals(survivorLedger, loc.ledger);
                newLocations.put(loc.entry, loc.location);
            }
        }
        assertEquals(40, newLocations.size());
        for (Map.Entry<Long, Long> e : newLocations.entrySet()) {
            ByteBuf entry = logger.readEntry(survivorLedger, e.getKey(), e.getValue());
            try {
                assertEquals(survivorLedger, entry.readLong());
                assertEquals(e.getKey().longValue(), entry.readLong());
                byte[] data = new byte[entry.readableBytes()];
                entry.readBytes(data);
                assertEquals(entryPayload(survivorLedger, e.getKey()),
                        new String(data, StandardCharsets.UTF_8));
            } finally {
                entry.release();
            }
        }
        logger.close();
    }

    /**
     * When the index does not account for all the surviving entries, the byte
     * accounting check detects the inconsistency: the log is deferred on the
     * first round and compacted by the scan-based path on the next round.
     */
    @Test
    public void testIndexInconsistencyFallsBackToScan() throws Exception {
        final long survivorLedger = 1L;
        final long deletedLedger = 2L;
        Map<Long, List<EntryLocation>> locations = writeEntries(survivorLedger, deletedLedger, 10, 1);

        // drop one entry from the index: the relocated bytes won't match the metadata
        List<EntryLocation> truncated = new ArrayList<>(locations.get(survivorLedger));
        truncated.remove(truncated.size() - 1);
        Map<Long, List<EntryLocation>> incompleteIndex = new HashMap<>(locations);
        incompleteIndex.put(survivorLedger, truncated);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetas(logger, deletedLedger);
        assertEquals(1, metas.size());

        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(incompleteIndex, relocations);
        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logId -> {
                    removedLogs.add(logId);
                    logger.removeEntryLog(logId);
                });

        // first round: deferred, nothing scanned nor removed
        assertFalse(compactor.compact(metas.get(0)));
        verify(spiedLogger, times(0)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertTrue(removedLogs.isEmpty());

        // second round: the scan-based path compacts the log anyway
        assertTrue(compactor.compact(metas.get(0)));
        verify(spiedLogger, times(1)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertEquals(1, removedLogs.size());

        // 9 entries relocated through the index before the mismatch was
        // detected, then the fallback scan relocates only the entry that was
        // still pointing to this log: the 9 already relocated entries are
        // skipped instead of being relocated twice
        int relocated = relocations.stream().mapToInt(List::size).sum();
        assertEquals(9 + 1, relocated);
        logger.close();
    }

    /**
     * With the storage not supporting the location lookup, the compaction uses the
     * scan-based path.
     */
    @Test
    public void testUnsupportedLookupFallsBackToScan() throws Exception {
        final long survivorLedger = 1L;
        final long deletedLedger = 2L;
        writeEntries(survivorLedger, deletedLedger, 5, 1);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetas(logger, deletedLedger);
        assertEquals(1, metas.size());

        CompactableLedgerStorage storage = mock(CompactableLedgerStorage.class);
        when(storage.getEntryLocationsInLog(anyLong(), anyLong(), anyInt())).thenReturn(null);

        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logId -> {
                    removedLogs.add(logId);
                    logger.removeEntryLog(logId);
                });

        assertTrue(compactor.compact(metas.get(0)));
        verify(spiedLogger, times(1)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertEquals(1, removedLogs.size());
        logger.close();
    }

    /**
     * When the index returns no location while the entry log metadata accounts
     * surviving bytes (e.g. a corrupted or lost index), the entry log must NOT be
     * deleted without relocation: the compaction falls back to the scan-based path.
     */
    @Test
    public void testEmptyIndexLookupFallsBackToScan() throws Exception {
        final long survivorLedger = 1L;
        final long deletedLedger = 2L;
        writeEntries(survivorLedger, deletedLedger, 5, 1);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetas(logger, deletedLedger);
        assertEquals(1, metas.size());

        CompactableLedgerStorage storage = mock(CompactableLedgerStorage.class);
        when(storage.ledgerExists(anyLong())).thenReturn(true);
        when(storage.getEntryLocationsInLog(anyLong(), anyLong(), anyInt()))
                .thenReturn(java.util.Collections.emptyList());

        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logId -> {
                    removedLogs.add(logId);
                    logger.removeEntryLog(logId);
                });

        assertTrue(compactor.compact(metas.get(0)));
        // the scan path relocated the surviving entries before deleting the log
        verify(spiedLogger, times(1)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertEquals(1, removedLogs.size());
        logger.close();
    }

    /**
     * Collects the entry log metas keeping all the ledgers, even the deleted
     * ones, to simulate stale bookkeeping of the entry log metadata.
     */
    private List<EntryLogMetadata> collectMetasKeepingAll(DefaultEntryLogger logger) throws Exception {
        List<EntryLogMetadata> metas = new ArrayList<>();
        for (Long logId : logger.getFlushedLogIds()) {
            EntryLogMetadata meta = logger.getEntryLogMetadata(logId, null);
            if (meta.isEmpty()) {
                continue;
            }
            metas.add(meta);
        }
        return metas;
    }

    /**
     * An entry log at or above the index-completeness watermark may still have
     * pending location index rows: it is skipped for one round (indexed by
     * then in the common case) and falls back to the scan-based path if it is
     * still not ready.
     */
    @Test
    public void testNotIndexedLogSkippedThenScanned() throws Exception {
        final long survivorLedger = 1L;
        final long deletedLedger = 2L;
        Map<Long, List<EntryLocation>> locations = writeEntries(survivorLedger, deletedLedger, 5, 2);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetas(logger, deletedLedger);
        assertEquals(2, metas.size());
        // use the second log: its id is positive, so the watermark can gate it
        EntryLogMetadata meta = metas.get(1);
        assertTrue(meta.getEntryLogId() > 0);

        // the index view is complete, but the log is at the watermark
        CompactableLedgerStorage storage = mockStorage(locations, new ArrayList<>());
        when(storage.getIndexCompleteLogId()).thenReturn(meta.getEntryLogId());

        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logId -> {
                    removedLogs.add(logId);
                    logger.removeEntryLog(logId);
                });

        // first round: skipped, nothing scanned nor removed
        assertFalse(compactor.compact(meta));
        verify(spiedLogger, times(0)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertTrue(removedLogs.isEmpty());

        // second round: still not indexed, the scan-based path compacts it
        assertTrue(compactor.compact(meta));
        verify(spiedLogger, times(1)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertEquals(1, removedLogs.size());
        logger.close();
    }

    /**
     * A ledger deleted after the entry log metadata was built has no index
     * rows anymore: it is not an inconsistency and must not trigger the
     * scan-based fallback. Only the surviving entries are relocated.
     */
    @Test
    public void testDeletedLedgerIsExemptedFromAccounting() throws Exception {
        final long survivorLedger = 1L;
        final long deletedLedger = 2L;
        Map<Long, List<EntryLocation>> locations = writeEntries(survivorLedger, deletedLedger, 10, 1);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        // the metadata still counts the deleted ledger
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());
        assertTrue(metas.get(0).containsLedger(deletedLedger));

        // the index has no row left for the deleted ledger
        Map<Long, List<EntryLocation>> indexView = new HashMap<>(locations);
        indexView.put(deletedLedger, new ArrayList<>());
        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(indexView, relocations);
        when(storage.ledgerExists(deletedLedger)).thenReturn(false);

        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logId -> {
                    removedLogs.add(logId);
                    logger.removeEntryLog(logId);
                });

        assertTrue(compactor.compact(metas.get(0)));
        // no fallback, no scan: the exempted ledger did not break the accounting
        verify(spiedLogger, times(0)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertEquals(1, removedLogs.size());
        // only the surviving entries have been relocated
        int relocated = relocations.stream().mapToInt(List::size).sum();
        assertEquals(10, relocated);
        logger.close();
    }

    /**
     * When every ledger with entries in the log has been deleted, there is
     * nothing to relocate: the entry log is removed without any compaction IO.
     */
    @Test
    public void testAllLedgersDeletedRemovesLogWithoutRelocation() throws Exception {
        final long survivorLedger = 1L;
        final long deletedLedger = 2L;
        writeEntries(survivorLedger, deletedLedger, 5, 1);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());

        Map<Long, List<EntryLocation>> indexView = new HashMap<>();
        indexView.put(survivorLedger, new ArrayList<>());
        indexView.put(deletedLedger, new ArrayList<>());
        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(indexView, relocations);
        when(storage.ledgerExists(anyLong())).thenReturn(false);

        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logId -> {
                    removedLogs.add(logId);
                    logger.removeEntryLog(logId);
                });

        assertTrue(compactor.compact(metas.get(0)));
        verify(spiedLogger, times(0)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        verify(storage, never()).updateEntriesLocations(anyList());
        assertEquals(1, removedLogs.size());
        assertTrue(relocations.isEmpty());
        logger.close();
    }

    /**
     * A ledger deleted between the index lookup and the accounting has no index
     * rows anymore but still passed the existence check: the accounting re-check
     * must exempt it instead of failing the whole entry log.
     */
    @Test
    public void testDeletedLedgerRaceExemptedOnAccountingRecheck() throws Exception {
        final long survivorLedger = 1L;
        final long doomedLedger = 2L;
        Map<Long, List<EntryLocation>> locations = writeEntries(survivorLedger, doomedLedger, 8, 1);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());

        Map<Long, List<EntryLocation>> indexView = new HashMap<>(locations);
        indexView.put(doomedLedger, new ArrayList<>());
        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(indexView, relocations);
        // the ledger still exists at lookup time, but is gone by the time the
        // accounting runs: deleteLedger removes the index rows before the ledger
        when(storage.ledgerExists(doomedLedger)).thenReturn(true, false);

        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logId -> {
                    removedLogs.add(logId);
                    logger.removeEntryLog(logId);
                });

        assertTrue(compactor.compact(metas.get(0)));
        // no fallback, no scan: the late deletion did not break the accounting
        verify(spiedLogger, times(0)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertEquals(1, removedLogs.size());
        // only the surviving entries have been relocated
        assertEquals(8, relocations.stream().mapToInt(List::size).sum());
        logger.close();
    }

    /**
     * The entries to relocate are interleaved in the entry log: reading them in
     * file offset order turns the strided reads into a sequential scan that the
     * kernel readahead can serve.
     */
    @Test
    public void testRelocationReadsInFileOffsetOrder() throws Exception {
        final long survivorLedger = 1L;
        final long deletedLedger = 2L;
        Map<Long, List<EntryLocation>> locations = writeEntries(survivorLedger, deletedLedger, 12, 1);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        // both ledgers survive: their entries are interleaved in the entry log
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());

        List<Long> readOrder = new ArrayList<>();
        doAnswer(inv -> {
            readOrder.add(inv.getArgument(2));
            return inv.callRealMethod();
        }).when(spiedLogger).readEntry(anyLong(), anyLong(), anyLong());

        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(locations, relocations);
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logId -> logger.removeEntryLog(logId));

        assertTrue(compactor.compact(metas.get(0)));

        List<Long> sorted = new ArrayList<>(readOrder);
        Collections.sort(sorted);
        assertEquals(sorted, readOrder);
        logger.close();
    }

    /**
     * A log whose accounting fails is skipped on the first attempt, so that the
     * entry logs that can be reclaimed quickly are processed first; it is
     * compacted by the scan-based path on the next round.
     */
    @Test
    public void testMismatchDeferredToNextRound() throws Exception {
        final long survivorLedger = 1L;
        final long deletedLedger = 2L;
        Map<Long, List<EntryLocation>> locations = writeEntries(survivorLedger, deletedLedger, 10, 1);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());

        // incomplete index view: the accounting will fail
        List<EntryLocation> truncated = new ArrayList<>(locations.get(survivorLedger));
        truncated.remove(truncated.size() - 1);
        Map<Long, List<EntryLocation>> incompleteIndex = new HashMap<>(locations);
        incompleteIndex.put(survivorLedger, truncated);
        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(incompleteIndex, relocations);

        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logId -> {
                    removedLogs.add(logId);
                    logger.removeEntryLog(logId);
                });

        // first round: deferred, no scan, nothing removed
        assertFalse(compactor.compact(metas.get(0)));
        verify(spiedLogger, times(0)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertTrue(removedLogs.isEmpty());

        // second round: falls back to the scan-based compaction
        assertTrue(compactor.compact(metas.get(0)));
        verify(spiedLogger, times(1)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertEquals(1, removedLogs.size());
        logger.close();
    }

    /**
     * Reproduces the orphan cycle observed in production: a partial index
     * lookup defers a log after relocating a subset of its entries; the
     * scan-based fallback must not relocate those entries again, otherwise
     * their copies in the previous relocation target become unreferenced and
     * that target log fails its own accounting when its compaction turn comes.
     */
    @Test
    public void testScanDoesNotCreateOrphans() throws Exception {
        final long liveLedger = 1L;
        final long otherLedger = 3L;
        final long fillerLedger = 2L;
        conf.setEntryLogSizeLimit(2048);

        // entry log X: 10 entries of liveLedger interleaved with 6 of otherLedger
        Map<Long, List<EntryLocation>> locations = new HashMap<>();
        DefaultEntryLogger writer = new DefaultEntryLogger(conf, dirsMgr);
        for (int i = 0; i < 10; i++) {
            locations.computeIfAbsent(liveLedger, k -> new ArrayList<>())
                    .add(new EntryLocation(liveLedger, i,
                            writer.addEntry(liveLedger, generateEntry(liveLedger, i).nioBuffer())));
            if (i < 6) {
                locations.computeIfAbsent(otherLedger, k -> new ArrayList<>())
                        .add(new EntryLocation(otherLedger, i,
                                writer.addEntry(otherLedger, generateEntry(otherLedger, i).nioBuffer())));
            }
        }
        writer.flush();
        writer.close();

        // the index initially knows only half of liveLedger's entries
        Map<Long, List<EntryLocation>> partialIndex = new HashMap<>();
        partialIndex.put(liveLedger, new ArrayList<>(locations.get(liveLedger).subList(0, 5)));
        partialIndex.put(otherLedger, locations.get(otherLedger));

        List<List<EntryLocation>> relocations = new ArrayList<>();
        List<Long> removedLogs = new ArrayList<>();
        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        CompactableLedgerStorage storage = mockStorage(partialIndex, relocations);
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logId -> {
                    removedLogs.add(logId);
                    logger.removeEntryLog(logId);
                });

        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());
        EntryLogMetadata metaX = metas.get(0);
        final long xId = metaX.getEntryLogId();

        // round 1: partial lookup -> accounting mismatch -> deferred. The 5
        // visible entries of liveLedger and the 6 of otherLedger have been
        // relocated into the current entry log Y
        assertFalse(compactor.compact(metaX));
        verify(spiedLogger, times(0)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());

        // roll the current entry log so the next relocations go into a
        // different log: the filler uses the deleted ledger, dropped from the
        // metadata like the garbage collector does
        ByteBuf filler = Unpooled.buffer(8 + 8 + 4096);
        filler.writeLong(fillerLedger);
        filler.writeLong(0L);
        filler.writeBytes(new byte[4096]);
        spiedLogger.addEntry(fillerLedger, filler.nioBuffer());

        // round 2: the deferred log is compacted by the scan-based path
        assertTrue(compactor.compact(metaX));
        verify(spiedLogger, times(1)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());

        // round 3: the log that received the round 1 relocations must carry
        // no unreferenced copy: it compacts through the index, no more scans
        long yId = relocations.get(0).get(0).location >> 32L;
        EntryLogMetadata metaY = logger.getEntryLogMetadata(yId, null);
        metaY.removeLedgerIf(l -> l == fillerLedger);
        assertTrue(metaY.containsLedger(liveLedger));
        assertTrue(compactor.compact(metaY));
        verify(spiedLogger, times(1)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertTrue(removedLogs.contains(yId));
        logger.close();
    }

    /**
     * An entry log with more surviving entries than
     * {@code compactionLocationIndexMaxEntries} is compacted by the scan-based
     * path: the index-driven path holds the locations of every surviving entry
     * on the heap until they are relocated, and pays off only when few entries
     * survive.
     */
    @Test
    public void testSurvivorsAboveMaxEntriesUseScanBasedCompaction() throws Exception {
        conf.setCompactionLocationIndexMaxEntries(25);
        long[] ledgers = {1L, 2L, 3L, 4L};
        // 40 surviving entries in one entry log
        Map<Long, List<EntryLocation>> locations = writeEntries(10, 1, ledgers);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());
        long logId = metas.get(0).getEntryLogId();

        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(locations, relocations);
        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logIdToRemove -> {
                    removedLogs.add(logIdToRemove);
                    logger.removeEntryLog(logIdToRemove);
                });

        assertTrue(compactor.compact(metas.get(0)));
        // falls back to the scan-based compaction in the same round
        verify(spiedLogger, times(1)).scanEntryLog(eq(logId), org.mockito.ArgumentMatchers.any());
        assertEquals(1, removedLogs.size());
        // the collection stops as soon as the cap is exceeded: three lookups, the
        // third one limited to the remaining budget
        verify(storage).getEntryLocationsInLog(anyLong(), eq(logId), eq(26));
        verify(storage).getEntryLocationsInLog(anyLong(), eq(logId), eq(16));
        verify(storage).getEntryLocationsInLog(anyLong(), eq(logId), eq(6));
        verify(storage, times(3)).getEntryLocationsInLog(anyLong(), anyLong(), anyInt());
        // nothing was relocated through the index before falling back: every
        // entry has been relocated once, by the scan
        assertRelocatedOnceAndReadable(logger, ledgers, 10, relocations);
        logger.close();
    }

    /**
     * The lookup itself is limited: with a single ledger holding more surviving
     * entries than the cap, its locations are never collected in full and the
     * scan-based path compacts the entry log.
     */
    @Test
    public void testSingleLedgerAboveMaxEntriesUsesScanBasedCompaction() throws Exception {
        conf.setCompactionLocationIndexMaxEntries(25);
        long[] ledgers = {1L};
        Map<Long, List<EntryLocation>> locations = writeEntries(40, 1, ledgers);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());
        long logId = metas.get(0).getEntryLogId();

        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(locations, relocations);
        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logIdToRemove -> {
                    removedLogs.add(logIdToRemove);
                    logger.removeEntryLog(logIdToRemove);
                });

        assertTrue(compactor.compact(metas.get(0)));
        verify(storage).getEntryLocationsInLog(eq(1L), eq(logId), eq(26));
        verify(storage, times(1)).getEntryLocationsInLog(anyLong(), anyLong(), anyInt());
        verify(spiedLogger, times(1)).scanEntryLog(eq(logId), org.mockito.ArgumentMatchers.any());
        assertRelocatedOnceAndReadable(logger, ledgers, 40, relocations);
        logger.close();
    }

    /**
     * Up to the cap exactly, the entry log stays on the index-driven path.
     */
    @Test
    public void testSurvivorsAtMaxEntriesStayOnIndexPath() throws Exception {
        conf.setCompactionLocationIndexMaxEntries(30);
        long[] ledgers = {1L, 2L, 3L};
        // exactly 30 surviving entries
        Map<Long, List<EntryLocation>> locations = writeEntries(10, 1, ledgers);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());

        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(locations, relocations);
        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logIdToRemove -> {
                    removedLogs.add(logIdToRemove);
                    logger.removeEntryLog(logIdToRemove);
                });

        assertTrue(compactor.compact(metas.get(0)));
        verify(spiedLogger, times(0)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertEquals(1, removedLogs.size());
        assertRelocatedOnceAndReadable(logger, ledgers, 10, relocations);
        logger.close();
    }

    /**
     * A cap of 0, or a negative one, sends every entry log with surviving entries
     * to the scan-based path.
     */
    @Test
    public void testNonPositiveMaxEntriesUsesScanBasedCompaction() throws Exception {
        Map<Long, List<EntryLocation>> locations = writeEntries(5, 2, 1L, 2L);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(2, metas.size());

        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(locations, relocations);
        List<Long> removedLogs = new ArrayList<>();
        int[] caps = {0, -1};
        for (int i = 0; i < caps.length; i++) {
            conf.setCompactionLocationIndexMaxEntries(caps[i]);
            EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                    logIdToRemove -> {
                        removedLogs.add(logIdToRemove);
                        logger.removeEntryLog(logIdToRemove);
                    });
            assertTrue(compactor.compact(metas.get(i)), "cap " + caps[i]);
        }
        verify(spiedLogger, times(2)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        assertEquals(2, removedLogs.size());
        // the budget is 1 for both caps, the negative one included: the fallback is
        // the cap one, not the "index returned no location" warning of an index
        // that looks empty
        verify(storage, times(2)).getEntryLocationsInLog(anyLong(), anyLong(), eq(1));
        loggerOutput.expect(events -> assertTrue(
                messages(events, Level.WARN, "returned no location").isEmpty()));
        logger.close();
    }

    /**
     * {@code Integer.MAX_VALUE} means "no limit": the lookup budget must not
     * overflow and the entry log stays on the index-driven path.
     */
    @Test
    public void testMaxIntMaxEntriesDoesNotOverflow() throws Exception {
        conf.setCompactionLocationIndexMaxEntries(Integer.MAX_VALUE);
        long[] ledgers = {1L, 2L, 3L};
        Map<Long, List<EntryLocation>> locations = writeEntries(10, 1, ledgers);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());

        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(locations, relocations);
        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logIdToRemove -> {
                    removedLogs.add(logIdToRemove);
                    logger.removeEntryLog(logIdToRemove);
                });

        assertTrue(compactor.compact(metas.get(0)));
        verify(spiedLogger, times(0)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        // the cap is clamped to Integer.MAX_VALUE - 1, so the budget fits in an int
        verify(storage).getEntryLocationsInLog(anyLong(), anyLong(), eq(Integer.MAX_VALUE));
        assertRelocatedOnceAndReadable(logger, ledgers, 10, relocations);
        logger.close();
    }

    /**
     * Without {@code compactionUseLocationIndex} the cap is irrelevant: no lookup
     * happens at all.
     */
    @Test
    public void testMaxEntriesIsIgnoredWithoutLocationIndex() throws Exception {
        conf.setCompactionUseLocationIndex(false);
        conf.setCompactionLocationIndexMaxEntries(1);
        long[] ledgers = {1L, 2L};
        Map<Long, List<EntryLocation>> locations = writeEntries(10, 1, ledgers);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());

        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(locations, relocations);
        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logIdToRemove -> {
                    removedLogs.add(logIdToRemove);
                    logger.removeEntryLog(logIdToRemove);
                });

        assertTrue(compactor.compact(metas.get(0)));
        verify(spiedLogger, times(1)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        verify(storage, never()).getEntryLocationsInLog(anyLong(), anyLong(), anyInt());
        assertRelocatedOnceAndReadable(logger, ledgers, 10, relocations);
        logger.close();
    }

    /**
     * A cap of 0 must not turn the shortcut for fully deleted entry logs into a
     * scan: there is nothing to relocate, the entry log is removed as is.
     */
    @Test
    public void testAllLedgersDeletedRemovedWithoutScanWithZeroMaxEntries() throws Exception {
        conf.setCompactionLocationIndexMaxEntries(0);
        writeEntries(5, 1, 1L, 2L);

        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        DefaultEntryLogger spiedLogger = spy(logger);
        List<EntryLogMetadata> metas = collectMetasKeepingAll(logger);
        assertEquals(1, metas.size());

        // the index has no row left for the deleted ledgers
        Map<Long, List<EntryLocation>> indexView = new HashMap<>();
        indexView.put(1L, new ArrayList<>());
        indexView.put(2L, new ArrayList<>());
        List<List<EntryLocation>> relocations = new ArrayList<>();
        CompactableLedgerStorage storage = mockStorage(indexView, relocations);
        when(storage.ledgerExists(anyLong())).thenReturn(false);

        List<Long> removedLogs = new ArrayList<>();
        EntryLogCompactor compactor = new EntryLogCompactor(conf, spiedLogger, storage,
                logIdToRemove -> {
                    removedLogs.add(logIdToRemove);
                    logger.removeEntryLog(logIdToRemove);
                });

        assertTrue(compactor.compact(metas.get(0)));
        verify(spiedLogger, times(0)).scanEntryLog(anyLong(), org.mockito.ArgumentMatchers.any());
        verify(storage, never()).updateEntriesLocations(anyList());
        assertEquals(1, removedLogs.size());
        logger.close();
    }

    /**
     * The log lines of the compactor, at the given level, whose message contains
     * the given fragment.
     */
    private static List<String> messages(List<LoggingEvent> events, Level level, String fragment) {
        return events.stream()
                .filter(event -> event.getLevel() == level
                        && EntryLogCompactor.class.getName().equals(event.getLoggerName())
                        && event.getMessage().contains(fragment))
                .map(LoggingEvent::getMessage)
                .collect(Collectors.toList());
    }

    /**
     * The fallback log only shows the clamped cap ("more than 0 surviving entries"),
     * so a negative setting is reported when the compactor is built. A setting of 0
     * or more, or a disabled index-driven compaction, is nothing to report.
     */
    @Test
    public void testNegativeMaxEntriesIsReportedWhenTheCompactorIsBuilt() throws Exception {
        DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
        try {
            CompactableLedgerStorage storage = mock(CompactableLedgerStorage.class);
            AbstractLogCompactor.LogRemovalListener remover = mock(AbstractLogCompactor.LogRemovalListener.class);

            // a negative setting
            conf.setCompactionLocationIndexMaxEntries(-5);
            new EntryLogCompactor(conf, logger, storage, remover);
            // a setting of 0: the lowest one with nothing to report
            conf.setCompactionLocationIndexMaxEntries(0);
            new EntryLogCompactor(conf, logger, storage, remover);
            // the index-driven compaction is off: the setting is irrelevant
            conf.setCompactionUseLocationIndex(false);
            conf.setCompactionLocationIndexMaxEntries(-5);
            new EntryLogCompactor(conf, logger, storage, remover);
        } finally {
            logger.close();
        }

        loggerOutput.expect(events -> {
            List<String> reports = messages(events, Level.WARN, "compactionLocationIndexMaxEntries");
            assertEquals(1, reports.size());
            assertTrue(reports.get(0).contains("compactionLocationIndexMaxEntries is -5"), reports.get(0));
        });
    }
}
