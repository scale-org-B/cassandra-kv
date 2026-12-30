/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.compaction;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.apache.cassandra.db.AbstractCompactionController;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RowIndexEntry;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileDataInput;
import org.apache.cassandra.utils.ByteBufferUtil;

public class CompactionIndexIter extends CompactionInfo.Holder implements AutoCloseable
{
    private final OperationType type;
    private final AbstractCompactionController controller;
    private List<SSTableReader> sstables;
    private List<Row> rowList;
    private int rowIndex;
    private final UUID compactionId;
    private final long totalBytes;
    private long bytesRead;
    private boolean needNext;
    public Set<Integer> generation_set = new HashSet<>();

    private final ActiveCompactionsTracker activeCompactions;

    public CompactionIndexIter(OperationType type, AbstractCompactionController controller,
                               Set<SSTableReader> _sstables, UUID compactionId) throws IOException
    {
        this.controller = controller;
        this.type = type;
        this.sstables = new ArrayList<>(_sstables);
        this.compactionId = compactionId;
        this.activeCompactions = ActiveCompactionsTracker.NOOP;
        this.bytesRead = 0;
        this.totalBytes = 0;

        sstables.sort(Comparator.comparing(o -> o.descriptor.generation));
        rowList = new ArrayList<>();
        for (SSTableReader st :
        sstables)
        {
            Row rowIt = new Row();
            rowIt.input = st.getIndexFile().createReader(0);
            rowIt.sst = st;
            rowIt.has_next();
            rowList.add(rowIt);
        }
        needNext = false;
    }

    @Override
    public CompactionInfo getCompactionInfo()
    {
        return new CompactionInfo(controller.cfs.metadata(),
                                  type,
                                  bytesRead,
                                  totalBytes,
                                  compactionId,
                                  sstables);
    }

    @Override
    public boolean isGlobal()
    {
        return false;
    }

    public boolean hasNext() throws IOException {
        if (needNext && !rowList.get(rowIndex).has_next()) {
            Row del = rowList.remove(rowIndex);
            del.input.close();
        }

        if (rowList.size() <= 0)
            return false;

        rowIndex = 0;
        List<Integer> removes = new ArrayList<>();

        for (int i = 1; i < rowList.size(); i++)
        {
            int ret = rowList.get(i).key.compareTo(rowList.get(rowIndex).key);
            if (ret < 0) {
                rowIndex = i;
            } else if (ret == 0) {
                if (!rowList.get(i).has_next()) {
                    removes.add(i);
                }
            }
        }
        for (int i = removes.size() - 1; i >= 0; i--)
        {
            Row del = rowList.remove(removes.get(i).intValue());
            del.input.close();
        }
        return true;
    }

    public Row next() {
        needNext = true;
        return rowList.get(rowIndex);
    }

    public UnfilteredRowIterator nextUnfilterd() {
        Row row = next();
        return row.sst.iterator(row.input, row.key, row.entry, Slices.ALL,
                         ColumnFilter.all(controller.cfs.metadata()),
                         false);
    }

    @Override
    public void close() throws IOException
    {
        for (Row r :
        rowList)
        {
            r.input.close();
        }
    }

    public class Row {
        public DecoratedKey key;
        public RowIndexEntry entry;
        private FileDataInput input;
        private SSTableReader sst;

        private boolean has_next() throws IOException {
            if (input != null && !input.isEOF()) {
                ByteBuffer indexKey = ByteBufferUtil.readWithShortLength(input);
                key = sst.decorateKey(indexKey);
                long position = input.readUnsignedVInt(); // read index
                int size = (int)input.readUnsignedVInt();
                assert size == 0;
                int generation = (int) input.readUnsignedVInt();
                if (generation == 0) {
                    generation = sst.descriptor.generation;
                }
                long length = input.readUnsignedVInt();
                generation_set.add(generation);
                entry = new RowIndexEntry<>(position, generation, length);
                return true;
            } else {
                return false;
            }
        }
    }

}
