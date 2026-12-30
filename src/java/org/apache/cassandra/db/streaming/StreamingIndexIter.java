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

import java.io.IOException;
import java.nio.ByteBuffer;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RowIndexEntry;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileDataInput;
import org.apache.cassandra.utils.ByteBufferUtil;

public class StreamingIndexIter implements AutoCloseable
{
    public DecoratedKey key;
    private RowIndexEntry entry;
    private FileDataInput input;
    private SSTableReader sst;
    private boolean valid;
    private Token end = null;

    public StreamingIndexIter(SSTableReader sstable)
    {
        this.input = sstable.getIndexFile().createReader(0);
        this.sst = sstable;
        this.valid = false;
    }

    public void setBounds(long indexPosition, Token endToken) throws IOException {
        input.seek(indexPosition);
        end = endToken;
    }

    public boolean has_next() {
        try
        {
            if (input != null && !input.isEOF()) {
                ByteBuffer indexKey = ByteBufferUtil.readWithShortLength(input);
                key = sst.decorateKey(indexKey);
                return next_entry();
            } else {
                valid = false;
                return false;
            }
        } catch (IOException e) {
            input = null;
            valid = false;
            return false;
        }
    }

    public boolean has_next_with_token() {
        try
        {
            if (input != null && !input.isEOF()){
                ByteBuffer indexKey = ByteBufferUtil.readWithShortLength(input);
                key = sst.decorateKey(indexKey);
                if (end != null && end.compareTo(key.getToken()) < 0) {
                    valid = false;
                    return false;
                }
                return next_entry();
            } else {
                valid = false;
                return false;
            }
        } catch (IOException e) {
            input = null;
            valid = false;
            return false;
        }
    }

    private boolean next_entry() throws IOException
    {
        long position = input.readUnsignedVInt();
        int size = (int)input.readUnsignedVInt();
        assert size == 0;
        int generation = (int) input.readUnsignedVInt();
        assert generation != 0;
        long length = input.readUnsignedVInt();
        entry = new RowIndexEntry<>(position, generation, length);
        valid = true;
        return true;
    }

    public RowIndexEntry next() {
        if (valid) {
            return entry;
        }
        return null;
    }

    @Override
    public void close() throws IOException
    {
        input.close();
    }
}