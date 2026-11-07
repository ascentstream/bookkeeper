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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyList;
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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.util.DiskChecker;
import org.apache.bookkeeper.util.IOUtils;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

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

    @Before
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

    @After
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
        Map<Long, List<EntryLocation>> locations = new HashMap<>();
        for (int log = 0; log < numLogs; log++) {
            DefaultEntryLogger logger = new DefaultEntryLogger(conf, dirsMgr);
            for (int i = 0; i < entriesPerLedger; i++) {
                long entryId = log * 100L + i;
                long loc1 = logger.addEntry(survivorLedger,
                        generateEntry(survivorLedger, entryId).nioBuffer());
                locations.computeIfAbsent(survivorLedger, k -> new ArrayList<>())
                        .add(new EntryLocation(survivorLedger, entryId, loc1));
                long loc2 = logger.addEntry(deletedLedger,
                        generateEntry(deletedLedger, entryId).nioBuffer());
                locations.computeIfAbsent(deletedLedger, k -> new ArrayList<>())
                        .add(new EntryLocation(deletedLedger, entryId, loc2));
            }
            logger.flush();
            logger.close();
        }
        return locations;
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
        when(storage.getEntryLocationsInLog(anyLong(), anyLong())).thenAnswer(inv -> {
            long ledgerId = inv.getArgument(0);
            long logId = inv.getArgument(1);
            TreeMap<Long, Long> rows = index.get(ledgerId);
            if (null == rows) {
                return null;
            }
            List<EntryLocation> inLog = new ArrayList<>();
            rows.forEach((entryId, location) -> {
                if ((location >> 32L) == logId) {
                    inLog.add(new EntryLocation(ledgerId, entryId, location));
                }
            });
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
            assertFalse("compacted log should be deleted: " + logId,
                    new File(curDir, Long.toHexString(logId) + ".log").exists());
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
        when(storage.getEntryLocationsInLog(anyLong(), anyLong())).thenReturn(null);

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
        when(storage.getEntryLocationsInLog(anyLong(), anyLong()))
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
}
