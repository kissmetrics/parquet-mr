/*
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
 */
package org.apache.parquet.hadoop;

import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.ColumnWriter;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;

/**
 * Transformer of column values
 */
public interface ColumnTransformer {

  /**
   * Checks whether a column chunk needs transforming at all, given the chunk's statistics.
   * <p>
   * When this returns false the chunk's encoded pages are copied verbatim, with no decode or
   * re-encode. It must therefore be conservative: returning false for a chunk that does contain
   * values needing transformation silently leaves them untransformed in the output.
   *
   * @param statistics Statistics of the column chunk to transform
   * @return Whether to transform the column chunk
   */
  boolean shouldTransform(Statistics statistics);

  /**
   * Reads exactly one record's worth of values from {@code reader} and writes the transformed
   * values to {@code writer}, leaving {@code reader} positioned at the first value of the next
   * record.
   * <p>
   * This is per <em>record</em>, not per column chunk, because a Parquet 1.11+
   * {@link org.apache.parquet.column.ColumnWriteStore} only emits pages for rows it has been told
   * about through {@code endRecord()} — the caller has to interleave record boundaries with the
   * writes, so it must be able to hand back control after each record.
   *
   * @param reader Reader positioned at the first value of the record to transform
   * @param writer Writer for the transformed values
   */
  void transformRecord(ColumnReader reader, ColumnWriter writer);
}
