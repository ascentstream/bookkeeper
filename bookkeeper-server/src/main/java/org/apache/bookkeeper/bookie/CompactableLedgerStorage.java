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

import java.io.IOException;
import java.util.List;
/**
 * Interface that identifies LedgerStorage implementations using EntryLogger and running periodic entries compaction.
 */
public interface CompactableLedgerStorage extends LedgerStorage {

    /**
     * Get an iterator over a range of ledger ids stored in the bookie.
     *
     * @param firstLedgerId first ledger id in the sequence (included)
     * @param lastLedgerId last ledger id in the sequence (not included)
     * @return
     */
    Iterable<Long> getActiveLedgersInRange(long firstLedgerId, long lastLedgerId)
            throws IOException;

    /**
     * Update the location of several entries.
     *
     * @param locations the list of locations to update
     * @throws IOException
     */
    void updateEntriesLocations(Iterable<EntryLocation> locations) throws IOException;

    /**
     * Flush the entries locations index for the compacted entries.
     *
     * @throws IOException
     */
    void flushEntriesLocationsIndex() throws IOException;

    /**
     * Returns the locations of the entries of the given ledger that live in the
     * given entry log, without scanning the entry log, for at most
     * {@code maxLocations} entries: the lookup stops once that many entries are
     * collected.
     *
     * <p>Used by index-driven compaction to relocate only the surviving entries
     * of an entry log. Implementations that cannot answer the query (no entry
     * location index) return null, and the caller falls back to the regular
     * scan-based compaction.
     *
     * @param ledgerId the ledger to look up
     * @param entryLogId the entry log the entries must belong to
     * @param maxLocations the maximum number of locations to collect; zero or less
     *                     collects nothing
     * @return the locations in increasing entry id order, empty if the ledger has
     *         no entry in the entry log, or null if the lookup is unsupported
     */
    default List<EntryLocation> getEntryLocationsInLog(long ledgerId, long entryLogId, int maxLocations)
            throws IOException {
        return null;
    }

    /**
     * Returns an entry log id watermark: every entry log whose id is strictly
     * lower than the returned value has all of its entries committed in the
     * entry location index, so its surviving entries can be located through
     * the index without racing with in-flight index flushes.
     *
     * <p>Entry logs at or above the watermark may still be receiving entries
     * from an in-flight flush whose location index batch has not been
     * committed yet: callers must use the regular scan-based compaction for
     * them.
     *
     * <p>The default implementation returns 0, which makes no entry log
     * eligible for the index-driven compaction.
     *
     * @return the entry log id watermark
     */
    default long getIndexCompleteLogId() {
        return 0;
    }

    /**
     * Returns the current location of the given entry in the entry location
     * index, 0 if the entry has no row, or -1 if the storage cannot answer
     * (no entry location index).
     *
     * <p>Used by the scan-based compaction to skip the entries whose live copy
     * already moved to another entry log (relocated by a previous partial
     * compaction round): relocating them again would leave a new unreferenced
     * copy behind.
     *
     * @param ledgerId the ledger of the entry
     * @param entryId the entry
     * @return the location of the entry, 0 if the entry has no row, -1 if the
     *         lookup is unsupported
     */
    default long getEntryLocation(long ledgerId, long entryId) throws IOException {
        return -1;
    }
}
