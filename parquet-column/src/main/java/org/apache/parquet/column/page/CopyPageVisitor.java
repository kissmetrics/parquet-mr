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
package org.apache.parquet.column.page;

import java.io.IOException;

/**
 * Visitor that copies an already-encoded data page straight into a {@link PageWriter}, with no
 * decode/re-encode round trip. The caller is responsible for having established that the source
 * and destination use the same compression codec — this visitor moves opaque bytes.
 */
public class CopyPageVisitor implements DataPage.Visitor<Void> {

  private final PageWriter pageWriter;
  private final int rowCount;

  /**
   * @param pageWriter Target for writing data pages
   * @param rowCount the number of rows in the page about to be visited, or a negative value if the
   *                 source file does not record it. A negative value suppresses column/offset index
   *                 construction for the destination column chunk rather than guessing.
   */
  public CopyPageVisitor(PageWriter pageWriter, int rowCount) {
    this.pageWriter = pageWriter;
    this.rowCount = rowCount;
  }

  @Override
  public Void visit(DataPageV1 page) {
    try {
      pageWriter.writeCompressedPage(
          page.getBytes(), page.getUncompressedSize(), page.getValueCount(),
          page.getIndexRowCount().orElse(rowCount),
          page.getStatistics(), page.getRlEncoding(), page.getDlEncoding(),
          page.getValueEncoding());
    } catch (IOException e) {
      throw new PageWriteException(e);
    }
    return null;
  }

  @Override
  public Void visit(DataPageV2 page) {
    if (!page.isCompressed()) {
      // The destination writer will stamp is_compressed=true on the header it emits, so handing it
      // uncompressed bytes would produce a file whose pages cannot be decoded. Refuse loudly
      // instead of writing something that only fails at read time.
      throw new PageWriteException(new IOException(
          "Cannot copy an uncompressed V2 data page through the compressed-page path: " + page));
    }
    try {
      pageWriter.writeCompressedPageV2(
          page.getRowCount(), page.getNullCount(), page.getValueCount(),
          page.getRepetitionLevels(), page.getDefinitionLevels(),
          page.getDataEncoding(), page.getData(), page.getUncompressedSize(),
          page.getStatistics());
    } catch (IOException e) {
      throw new PageWriteException(e);
    }
    return null;
  }

  /**
   * Wrapper for checked `IOException` instances thrown by visitors
   */
  public static class PageWriteException extends RuntimeException {

    public PageWriteException(IOException cause) {
      super(cause);
    }
  }
}
