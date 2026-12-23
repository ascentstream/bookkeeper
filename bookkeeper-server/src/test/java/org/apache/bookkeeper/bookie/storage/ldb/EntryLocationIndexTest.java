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
package org.apache.bookkeeper.bookie.storage.ldb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.test.TestStatsProvider;
import org.junit.jupiter.api.Test;

/**
 * Unit test for {@link EntryLocationIndex}.
 */
public class EntryLocationIndexTest {

    private final ServerConfiguration serverConfiguration = new ServerConfiguration();

    @Test
    public void deleteLedgerTest() throws Exception {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        // Add some dummy indexes
        idx.addLocation(40312, 0, 1);
        idx.addLocation(40313, 10, 2);
        idx.addLocation(40320, 0, 3);

        // Add more indexes in a different batch
        idx.addLocation(40313, 11, 5);
        idx.addLocation(40313, 12, 6);
        idx.addLocation(40320, 1, 7);
        idx.addLocation(40312, 3, 4);

        idx.delete(40313);

        assertEquals(1, idx.getLocation(40312, 0));
        assertEquals(4, idx.getLocation(40312, 3));
        assertEquals(3, idx.getLocation(40320, 0));
        assertEquals(7, idx.getLocation(40320, 1));

        assertEquals(2, idx.getLocation(40313, 10));
        assertEquals(5, idx.getLocation(40313, 11));
        assertEquals(6, idx.getLocation(40313, 12));

        idx.removeOffsetFromDeletedLedgers();

        // After flush the keys will be removed
        assertEquals(0, idx.getLocation(40313, 10));
        assertEquals(0, idx.getLocation(40313, 11));
        assertEquals(0, idx.getLocation(40313, 12));

        idx.close();
    }

    @Test
    public void deleteBatchLedgersTest() throws Exception {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        int numLedgers = 1000;
        int numEntriesPerLedger = 100;

        int location = 0;
        try (KeyValueStorage.Batch batch = idx.newBatch()) {
            for (int entryId = 0; entryId < numEntriesPerLedger; ++entryId) {
                for (int ledgerId = 0; ledgerId < numLedgers; ++ledgerId) {
                    idx.addLocation(batch, ledgerId, entryId, location);
                    location++;
                }
            }
            batch.flush();
        }

        int expectedLocation = 0;
        for (int entryId = 0; entryId < numEntriesPerLedger; ++entryId) {
            for (int ledgerId = 0; ledgerId < numLedgers; ++ledgerId) {
                assertEquals(expectedLocation, idx.getLocation(ledgerId, entryId));
                expectedLocation++;
            }
        }

        for (int ledgerId = 0; ledgerId < numLedgers; ++ledgerId) {
            if (ledgerId % 2 == 0) {
                idx.delete(ledgerId);
            }
        }

        expectedLocation = 0;
        for (int entryId = 0; entryId < numEntriesPerLedger; ++entryId) {
            for (int ledgerId = 0; ledgerId < numLedgers; ++ledgerId) {
                assertEquals(expectedLocation, idx.getLocation(ledgerId, entryId));
                expectedLocation++;
            }
        }

        idx.removeOffsetFromDeletedLedgers();

        expectedLocation = 0;
        for (int entryId = 0; entryId < numEntriesPerLedger; ++entryId) {
            for (int ledgerId = 0; ledgerId < numLedgers; ++ledgerId) {
                if (ledgerId % 2 == 0) {
                    assertEquals(0, idx.getLocation(ledgerId, entryId));
                } else {
                    assertEquals(expectedLocation, idx.getLocation(ledgerId, entryId));
                }
                expectedLocation++;
            }
        }

        idx.close();
    }

    // this tests if a ledger is added after it has been deleted
    @Test
    public void addLedgerAfterDeleteTest() throws Exception {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        // Add some dummy indexes
        idx.addLocation(40312, 0, 1);
        idx.addLocation(40313, 10, 2);
        idx.addLocation(40320, 0, 3);

        idx.delete(40313);

        // Add more indexes in a different batch
        idx.addLocation(40313, 11, 5);
        idx.addLocation(40313, 12, 6);
        idx.addLocation(40320, 1, 7);
        idx.addLocation(40312, 3, 4);

        idx.removeOffsetFromDeletedLedgers();

        assertEquals(0, idx.getLocation(40313, 11));
        assertEquals(0, idx.getLocation(40313, 12));

        idx.close();
    }

    // test non exist entry
    @Test
    public void testDeleteSpecialEntry() throws IOException {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                                                        tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        // Add some dummy indexes
        idx.addLocation(40312, -1, 1);
        idx.addLocation(40313, 10, 2);
        idx.addLocation(40320, 0, 3);

        // Add more indexes in a different batch
        idx.addLocation(40313, 11, 5);
        idx.addLocation(40313, 12, 6);
        idx.addLocation(40320, 1, 7);

        // delete a non exist entry
        idx.delete(40312);
        idx.removeOffsetFromDeletedLedgers();

        // another delete entry operation shouldn't effected
        idx.delete(40313);
        idx.removeOffsetFromDeletedLedgers();
        assertEquals(0, idx.getLocation(40312, 10));
    }

    @Test
    public void testEntryIndexLookupLatencyStats() throws IOException {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        TestStatsProvider statsProvider = new TestStatsProvider();
        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), statsProvider.getStatsLogger("scope"));

        // Add some dummy indexes
        idx.addLocation(40313, 11, 5);

        // successful lookup
        assertEquals(5, idx.getLocation(40313, 11));
        TestStatsProvider.TestOpStatsLogger lookupEntryLocationOpStats =
                statsProvider.getOpStatsLogger("scope.lookup-entry-location");
        assertEquals(1, lookupEntryLocationOpStats.getSuccessCount());
        assertTrue(lookupEntryLocationOpStats.getSuccessAverage() > 0);

        // failed lookup
        assertEquals(0, idx.getLocation(12345, 1));
        assertEquals(1, lookupEntryLocationOpStats.getFailureCount());
        assertEquals(1, lookupEntryLocationOpStats.getSuccessCount());
    }

    @Test
    public void testForEachEntryLocationFromStopsWhenVisitorReturnsFalse() throws IOException {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        // ledger 100 spans three entry logs: entries 0-4 in log 1, 5/7/9 in log 2, 20/21 in log 3
        for (int i = 0; i <= 4; i++) {
            idx.addLocation(100, i, (1L << 32) | (100L + i));
        }
        idx.addLocation(100, 5, (2L << 32) | 200L);
        idx.addLocation(100, 7, (2L << 32) | 300L);
        idx.addLocation(100, 9, (2L << 32) | 400L);
        idx.addLocation(100, 20, (3L << 32) | 500L);
        idx.addLocation(100, 21, (3L << 32) | 600L);

        // the iteration stops as soon as the visitor returns false, here when the
        // entries move to another entry log
        List<Long> visited = new ArrayList<>();
        idx.forEachEntryLocationFrom(100, 5, (entryId, location) -> {
            if ((location >> 32L) != 2L) {
                return false;
            }
            visited.add(entryId);
            return true;
        });
        assertEquals(Arrays.asList(5L, 7L, 9L), visited);

        // iterating from an entry id in the middle skips nothing: ceil semantics
        List<Long> fromMiddle = new ArrayList<>();
        idx.forEachEntryLocationFrom(100, 6, (entryId, location) -> {
            fromMiddle.add(entryId);
            return fromMiddle.size() < 2;
        });
        assertEquals(Arrays.asList(7L, 9L), fromMiddle);

        idx.close();
    }

    @Test
    public void testInterleavedLocationsInLogCollected() throws IOException {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        // ledger 700: the entries of log 5 are split by an entry relocated to the
        // newer log 9 by a previous compaction
        idx.addLocation(700, 0, (5L << 32) | 10L);
        idx.addLocation(700, 1, (5L << 32) | 20L);
        idx.addLocation(700, 2, (9L << 32) | 30L);
        idx.addLocation(700, 3, (5L << 32) | 40L);
        idx.addLocation(700, 4, (5L << 32) | 50L);
        idx.addLocation(700, 5, (6L << 32) | 60L);

        // ledger 800: old entries relocated INTO log 5 (low entry ids), original
        // entries still in the older log 3 between them and the entries written
        // into log 5: the location log id is not monotonic over the entry ids
        idx.addLocation(800, 0, (5L << 32) | 10L);
        idx.addLocation(800, 1, (3L << 32) | 20L);
        idx.addLocation(800, 2, (5L << 32) | 30L);

        List<Long> inLog5 = new ArrayList<>();
        idx.forEachEntryLocationInLog(700, 5, (entryId, location) -> inLog5.add(entryId));
        assertEquals(Arrays.asList(0L, 1L, 3L, 4L), inLog5);

        List<Long> inLog5b = new ArrayList<>();
        idx.forEachEntryLocationInLog(800, 5, (entryId, location) -> inLog5b.add(entryId));
        assertEquals(Arrays.asList(0L, 2L), inLog5b);

        // a single interleaved entry of another log is still found
        List<Long> inLog9 = new ArrayList<>();
        idx.forEachEntryLocationInLog(700, 9, (entryId, location) -> inLog9.add(entryId));
        assertEquals(Arrays.asList(2L), inLog9);

        // unknown ledger or log without entries: empty
        List<Long> empty = new ArrayList<>();
        idx.forEachEntryLocationInLog(999, 5, (entryId, location) -> empty.add(entryId));
        idx.forEachEntryLocationInLog(700, 4, (entryId, location) -> empty.add(entryId));
        assertEquals(Collections.emptyList(), empty);

        idx.close();
    }

    @Test
    public void testForEachEntryLocationLedgerBoundary() throws IOException {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        // ledger 100 with a gap: entries 1, 3, 4
        idx.addLocation(100, 1, (1L << 32) | 10L);
        idx.addLocation(100, 3, (1L << 32) | 30L);
        idx.addLocation(100, 4, (1L << 32) | 40L);
        // ledger 200 rows must never leak into an iteration of ledger 100
        idx.addLocation(200, 0, (2L << 32) | 50L);
        idx.addLocation(200, 1, (2L << 32) | 60L);

        // full scan of ledger 100 stops at the ledger boundary
        List<Long> visited = new ArrayList<>();
        idx.forEachEntryLocationFrom(100, 0, (entryId, location) -> {
            visited.add(entryId);
            return true;
        });
        assertEquals(Arrays.asList(1L, 3L, 4L), visited);

        // starting past the last entry of the ledger: the next row belongs to
        // ledger 200 and must be rejected by the boundary, not visited
        List<Long> pastEnd = new ArrayList<>();
        idx.forEachEntryLocationFrom(100, 5, (entryId, location) -> {
            pastEnd.add(entryId);
            return true;
        });
        assertEquals(Collections.emptyList(), pastEnd);

        // the ledger with the highest id ends by exhausting the index
        List<Long> highest = new ArrayList<>();
        idx.forEachEntryLocationFrom(200, 0, (entryId, location) -> {
            highest.add(entryId);
            return true;
        });
        assertEquals(Arrays.asList(0L, 1L), highest);

        // unknown ledger below the highest existing one: empty
        List<Long> unknown = new ArrayList<>();
        idx.forEachEntryLocationFrom(150, 0, (entryId, location) -> {
            unknown.add(entryId);
            return true;
        });
        assertEquals(Collections.emptyList(), unknown);

        idx.close();
    }
}
