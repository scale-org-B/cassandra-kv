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

package org.apache.cassandra.db.streaming;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RowIndexEntry;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Downsampling;
import org.apache.cassandra.io.sstable.IndexSummary;
import org.apache.cassandra.io.sstable.IndexSummaryBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.io.sstable.Descriptor.TMP_EXT;

public class StreamingIndexUpdateWriter implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(StreamingIndexUpdateWriter.class);

    private final SequentialWriter indexFile;
    public final IndexSummaryBuilder summary;
    private final SSTableReader sst;
    protected final RowIndexEntry.IndexSerializer rowIndexEntrySerializer;
    private final SequentialWriterOption writerOption = SequentialWriterOption.newBuilder()
                                                                              .trickleFsync(DatabaseDescriptor.getTrickleFsync())
                                                                              .trickleFsyncByteInterval(DatabaseDescriptor.getTrickleFsyncIntervalInKb() * 1024)
                                                                              .build();


    StreamingIndexUpdateWriter(final SSTableReader sst)
    {
        this.sst = sst;
        indexFile = new SequentialWriter(new File(sst.descriptor.filenameFor(Component.PRIMARY_INDEX) + TMP_EXT), writerOption);
        summary = new IndexSummaryBuilder(sst.estimatedKeys(), sst.metadata().params.minIndexInterval, Downsampling.BASE_SAMPLING_LEVEL);
        indexFile.setPostFlushListener(() -> summary.markIndexSynced(indexFile.getLastFlushOffset()));
        this.rowIndexEntrySerializer = sst.descriptor.version.getSSTableFormat().getIndexSerializer(sst.metadata(), sst.descriptor.version, sst.header);
    }

    public static String TmpFileName(final SSTableReader sst, Component type) {
        return sst.descriptor.filenameFor(type) + TMP_EXT;
    }

    public static boolean CreateTmp(SSTableReader sstable) {
        String path = TmpFileName(sstable, Component.DATA);
        try (FileChannel c_sst_out = new FileOutputStream(path).getChannel();
             StreamingIndexIter indexIter = new StreamingIndexIter(sstable);
             StreamingIndexUpdateWriter indexWriter = new StreamingIndexUpdateWriter(sstable))
        {
            Map<Integer, FileChannel> channelMap = new HashMap<>();
            while (indexIter.has_next()) {
                RowIndexEntry entry = indexIter.next();
                FileChannel itC = channelMap.get(entry.generation);
                if (itC == null) {
                    itC = new FileInputStream(sstable.descriptor.filenameFornewgen(entry.generation)).getChannel();
                    channelMap.put(entry.generation, itC);
                }
                itC.transferTo(entry.position, entry.length, c_sst_out);
                indexWriter.append(indexIter.key, entry, c_sst_out.size());
            }
            for (FileChannel fc:
            channelMap.values())
            {
                fc.close();
            }
        }catch (IOException e) {
            logger.error("CreateTmp err {} {}", path, e.getMessage());
            return false;
        }
        return true;
    }

    public static String PartialDataName(final SSTableReader sst) {
        return sst.descriptor.filenameFor(Component.DATA) + ".pat";
    }

    public static List<SSTableReader.PartitionPositionBounds>
        CreatePartial(SSTableReader sstable, List<Range<Token>> ranges) {
        List<SSTableReader.PartitionPositionBounds> sections = new ArrayList<>();
        List<SSTableReader.IndexesBounds> indexeSect = sstable.getIndexesForRanges(ranges);
        try (FileChannel c_sst_out = new FileOutputStream(PartialDataName(sstable)).getChannel();
             StreamingIndexIter indexIter = new StreamingIndexIter(sstable))
        {
            Map<Integer, FileChannel> channelMap = new HashMap<>();
            for (int i = 0; i < indexeSect.size(); i++)
            {
                indexIter.setBounds(indexeSect.get(i).lowerPosition, ranges.get(i).right);
                long start = c_sst_out.size();
                while (indexIter.has_next_with_token()) {
                    RowIndexEntry entry = indexIter.next();
                    FileChannel itC = channelMap.get(entry.generation);
                    if (itC == null) {
                        itC = new FileInputStream(sstable.descriptor.filenameFornewgen(entry.generation)).getChannel();
                        channelMap.put(entry.generation, itC);
                    }
                    itC.transferTo(entry.position, entry.length, c_sst_out);
                }
                long end = c_sst_out.size();
                sections.add(new SSTableReader.PartitionPositionBounds(start, end));
            }
            for (FileChannel fc:
            channelMap.values())
            {
                fc.close();
            }
        }catch (IOException e) {
            return null;
        }
        return sections;
    }

    public void append(DecoratedKey key, RowIndexEntry indexEntry, long dataEnd) throws IOException
    {
        long indexStart = indexFile.position();
        try
        {
            ByteBufferUtil.writeWithShortLength(key.getKey(), indexFile); // index key: (size + key)
            rowIndexEntrySerializer.serialize(indexEntry, indexFile, null); // offset + file number
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, indexFile.getPath());
        }
        long indexEnd = indexFile.position();

        summary.maybeAddEntry(key, indexStart, indexEnd, dataEnd);
    }

    @Override
    public void close() throws IOException
    {
        // truncate index file
        long position = indexFile.position();
        indexFile.prepareToCommit();
        FileUtils.truncate(indexFile.getPath(), position);

        // save summary
        summary.prepareToCommit();
        try (IndexSummary indexSummary = summary.build(sst.getPartitioner()))
        {
            SSTableReader.saveSummary(sst.descriptor, sst.first, sst.last, indexSummary, TMP_EXT);
        }

        indexFile.commit(null);
        summary.close();
        indexFile.close();
    }

}