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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.CompressionConverter.TransParquetFileReader;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_1_0;
import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_2_0;
import static org.apache.parquet.filter2.predicate.FilterApi.eq;
import static org.apache.parquet.filter2.predicate.FilterApi.intColumn;
import static org.apache.parquet.hadoop.CoalesceTestSupport.blocksFor;
import static org.apache.parquet.hadoop.CoalesceTestSupport.chunkFor;
import static org.apache.parquet.hadoop.CoalesceTestSupport.groupReaderFor;
import static org.apache.parquet.hadoop.CoalesceTestSupport.openReader;
import static org.apache.parquet.hadoop.CoalesceTestSupport.rowCountOf;
import static org.apache.parquet.hadoop.CoalesceTestSupport.stripStatistics;
import static org.apache.parquet.hadoop.CoalesceTestSupport.writerFor;
import static org.apache.parquet.hadoop.TestUtils.enforceEmptyDir;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.GZIP;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TestParquetFileCoalescer {

  private static final CompressionCodecName CODEC_NAME = GZIP;
  private static final int BLOCK_SIZE = 2048;
  private static final int PAGE_SIZE = 512;

  private static final int FILE1_RECORDS = 400;
  private static final int FILE2_RECORDS = 30;

  private final Configuration conf = new Configuration();

  private final MessageType schema = Types.buildMessage()
      .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32).named("id")
      .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
      .as(LogicalTypeAnnotation.stringType()).named("name")
      .named("CoalesceTest");

  private final SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);

  private Path testDir;
  private Path file1;
  private Path file2;
  private Path outputFile;
  private ParquetFileCoalescer parquetFileCoalescer;

  private Group makeRecord(int id, String name) {
    return groupFactory.newGroup().append("id", id).append("name", name);
  }

  private static String nameOf(int id) {
    return id < FILE1_RECORDS
        ? String.format("Record %d", id)
        : String.format("Other record %d", id);
  }

  private void writeSourceFiles() throws IOException {
    // Spans more than one block, leaving the final block as a fragment.
    file1 = new Path(testDir, "file1.parquet");
    ParquetWriter<Group> writer = writerFor(conf, schema, file1, CODEC_NAME,
        BLOCK_SIZE, PAGE_SIZE, false, PARQUET_1_0);
    for (int i = 0; i < FILE1_RECORDS; i++)
      writer.write(makeRecord(i, nameOf(i)));
    writer.close();

    // One small block, which should be coalesced with the final block of the
    // first file rather than being appended as a fragment of its own.
    file2 = new Path(testDir, "file2.parquet");
    writer = writerFor(conf, schema, file2, CODEC_NAME, BLOCK_SIZE, PAGE_SIZE,
        false, PARQUET_1_0);
    for (int i = FILE1_RECORDS; i < FILE1_RECORDS + FILE2_RECORDS; i++)
      writer.write(makeRecord(i, nameOf(i)));
    writer.close();
  }

  @Before
  public void setUp() throws Exception {
    testDir = new Path("target/tests/TestParquetFileCoalescer/");
    enforceEmptyDir(conf, testDir);

    parquetFileCoalescer = new ParquetFileCoalescer(conf, schema, BLOCK_SIZE,
        PAGE_SIZE, CODEC_NAME);

    writeSourceFiles();
    outputFile = new Path(testDir, "output.parquet");
  }

  @After
  public void tearDown() throws Exception {
    parquetFileCoalescer.close();
  }

  private void coalesce(Path first, Path second) throws IOException {
    ParquetFileWriter fileWriter = new ParquetFileWriter(conf, schema, outputFile);
    fileWriter.start();
    parquetFileCoalescer.coalesceFiles(fileWriter, first, second);
    fileWriter.end(Collections.<String, String>emptyMap());
  }

  private void assertAllRecordsInOrder(Path file, int expectedCount) throws IOException {
    ParquetReader<Group> reader = groupReaderFor(conf, file);
    try {
      for (int i = 0; i < expectedCount; i++) {
        Group group = reader.read();
        assertNotNull("missing record " + i, group);
        assertEquals(i, group.getInteger("id", 0));
        assertEquals(nameOf(i), group.getString("name", 0));
      }
      assertNull("more records than expected", reader.read());
    } finally {
      reader.close();
    }
  }

  @Test
  public void testCoalescing() throws Exception {
    int sourceBlocks = blocksFor(conf, file1).size() + blocksFor(conf, file2).size();
    assertTrue("fixture should leave a block fragment to coalesce",
        blocksFor(conf, file1).size() >= 2);
    assertEquals(1, blocksFor(conf, file2).size());

    coalesce(file1, file2);

    // The whole point of the coalescer: the fragment at the end of the first
    // file and the whole of the second end up in one block, so the output has
    // fewer blocks than the inputs did between them.
    assertTrue("coalescing should reduce the block count",
        blocksFor(conf, outputFile).size() < sourceBlocks);

    assertEquals(FILE1_RECORDS + FILE2_RECORDS, rowCountOf(conf, outputFile));
    assertAllRecordsInOrder(outputFile, FILE1_RECORDS + FILE2_RECORDS);
  }

  @Test
  public void testCoalescedOutputSupportsPredicatePushdown() throws Exception {
    coalesce(file1, file2);

    // One id from the block-copied head, one from the last block of the first
    // file, one from the second file. Each has to survive row-group, column
    // index and record level filtering.
    for (int id : new int[] {0, 7, FILE1_RECORDS - 1, FILE1_RECORDS,
        FILE1_RECORDS + FILE2_RECORDS - 1}) {
      ParquetReader<Group> reader = ParquetReader
          .builder(new GroupReadSupport(), outputFile)
          .withConf(conf)
          .withFilter(FilterCompat.get(eq(intColumn("id"), id)))
          .build();
      try {
        Group group = reader.read();
        assertNotNull("predicate id=" + id + " matched nothing", group);
        assertEquals(id, group.getInteger("id", 0));
        assertEquals(nameOf(id), group.getString("name", 0));
        assertNull(reader.read());
      } finally {
        reader.close();
      }
    }
  }

  @Test
  public void testCoalescedOutputCarriesColumnIndexes() throws Exception {
    coalesce(file1, file2);

    TransParquetFileReader reader = openReader(conf, outputFile);
    try {
      List<BlockMetaData> blocks = reader.getFooter().getBlocks();
      BlockMetaData lastBlock = blocks.get(blocks.size() - 1);
      for (ColumnDescriptor column : schema.getColumns()) {
        ColumnChunkMetaData chunk = chunkFor(lastBlock, column);
        assertNotNull("page-appended block lost the column index for "
            + chunk.getPath(), reader.readColumnIndex(chunk));
        assertTrue("page-appended block lost the statistics for "
            + chunk.getPath(), chunk.getStatistics().hasNonNullValue());
      }
    } finally {
      reader.close();
    }
  }

  /**
   * The dangerous case. When the source pages carry no usable min/max, the
   * coalescer must publish no statistics at all rather than statistics derived
   * from the pages that happened to have them — otherwise a reader would prune
   * pages that do hold matching rows and the rows would vanish silently.
   */
  @Test
  public void testUntrustedSourceStatisticsAreNotPublished() throws Exception {
    Path strippedFile1 = new Path(testDir, "file1-nostats.parquet");
    Path strippedFile2 = new Path(testDir, "file2-nostats.parquet");
    stripStatistics(conf, schema, file1, strippedFile1);
    stripStatistics(conf, schema, file2, strippedFile2);

    coalesce(strippedFile1, strippedFile2);

    assertEquals(FILE1_RECORDS + FILE2_RECORDS, rowCountOf(conf, outputFile));
    assertAllRecordsInOrder(outputFile, FILE1_RECORDS + FILE2_RECORDS);

    TransParquetFileReader reader = openReader(conf, outputFile);
    try {
      List<BlockMetaData> blocks = reader.getFooter().getBlocks();
      BlockMetaData lastBlock = blocks.get(blocks.size() - 1);
      for (ColumnDescriptor column : schema.getColumns()) {
        ColumnChunkMetaData chunk = chunkFor(lastBlock, column);
        assertNull("published a column index built from untrusted statistics for "
            + chunk.getPath(), reader.readColumnIndex(chunk));
        assertFalse("published a min/max derived from untrusted statistics for "
            + chunk.getPath(), chunk.getStatistics().hasNonNullValue());
      }
    } finally {
      reader.close();
    }

    // And a predicate still finds every row, because nothing can be pruned.
    for (int id : new int[] {0, FILE1_RECORDS - 1, FILE1_RECORDS,
        FILE1_RECORDS + FILE2_RECORDS - 1}) {
      ParquetReader<Group> filtered = ParquetReader
          .builder(new GroupReadSupport(), outputFile)
          .withConf(conf)
          .withFilter(FilterCompat.get(eq(intColumn("id"), id)))
          .build();
      try {
        Group group = filtered.read();
        assertNotNull("predicate id=" + id + " matched nothing", group);
        assertEquals(id, group.getInteger("id", 0));
      } finally {
        filtered.close();
      }
    }
  }

  @Test
  public void testCoalescingWhenFirstFileHasASingleBlock() throws Exception {
    Path smallFile1 = new Path(testDir, "small1.parquet");
    ParquetWriter<Group> writer = writerFor(conf, schema, smallFile1, CODEC_NAME,
        BLOCK_SIZE, PAGE_SIZE, false, PARQUET_1_0);
    writer.write(makeRecord(0, nameOf(0)));
    writer.write(makeRecord(1, nameOf(1)));
    writer.close();
    assertEquals(1, blocksFor(conf, smallFile1).size());

    Path smallFile2 = new Path(testDir, "small2.parquet");
    writer = writerFor(conf, schema, smallFile2, CODEC_NAME, BLOCK_SIZE,
        PAGE_SIZE, false, PARQUET_1_0);
    writer.write(makeRecord(FILE1_RECORDS, nameOf(FILE1_RECORDS)));
    writer.close();

    coalesce(smallFile1, smallFile2);

    assertEquals(1, blocksFor(conf, outputFile).size());
    assertEquals(3, rowCountOf(conf, outputFile));

    ParquetReader<Group> reader = groupReaderFor(conf, outputFile);
    try {
      assertEquals(0, reader.read().getInteger("id", 0));
      assertEquals(1, reader.read().getInteger("id", 0));
      assertEquals(FILE1_RECORDS, reader.read().getInteger("id", 0));
      assertNull(reader.read());
    } finally {
      reader.close();
    }
  }

  @Test
  public void testDictionaryEncodedInputIsRejected() throws Exception {
    Path dictionaryFile = new Path(testDir, "dictionary.parquet");
    ParquetWriter<Group> writer = writerFor(conf, schema, dictionaryFile,
        CODEC_NAME, BLOCK_SIZE, PAGE_SIZE, true, PARQUET_1_0);
    // Repeated values, so the writer actually emits a dictionary page rather
    // than falling back to PLAIN.
    writer.write(makeRecord(FILE1_RECORDS, "repeated"));
    writer.write(makeRecord(FILE1_RECORDS + 1, "repeated"));
    writer.close();

    // Guard the fixture: if the writer ever stops emitting a dictionary page
    // here the test would pass while testing nothing.
    ColumnDescriptor nameColumn = schema.getColumns().get(1);
    assertTrue("fixture no longer produces a dictionary page",
        chunkFor(blocksFor(conf, dictionaryFile).get(0), nameColumn)
            .hasDictionaryPage());

    try {
      coalesce(file1, dictionaryFile);
      fail("expected dictionary-encoded input to be rejected");
    } catch (IllegalArgumentException expected) {
      assertTrue(expected.getMessage(),
          expected.getMessage().contains("dictionary"));
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void testMismatchedCodecIsRejected() throws Exception {
    Path snappyFile = new Path(testDir, "snappy.parquet");
    ParquetWriter<Group> writer = writerFor(conf, schema, snappyFile,
        CompressionCodecName.SNAPPY, BLOCK_SIZE, PAGE_SIZE, false, PARQUET_1_0);
    writer.write(makeRecord(FILE1_RECORDS, nameOf(FILE1_RECORDS)));
    writer.close();

    coalesce(file1, snappyFile);
  }

  @Test
  public void testCoalescingV2DataPages() throws Exception {
    Path v2File1 = new Path(testDir, "v2-file1.parquet");
    ParquetWriter<Group> writer = writerFor(conf, schema, v2File1, CODEC_NAME,
        BLOCK_SIZE, PAGE_SIZE, false, PARQUET_2_0);
    for (int i = 0; i < FILE1_RECORDS; i++)
      writer.write(makeRecord(i, nameOf(i)));
    writer.close();

    Path v2File2 = new Path(testDir, "v2-file2.parquet");
    writer = writerFor(conf, schema, v2File2, CODEC_NAME, BLOCK_SIZE, PAGE_SIZE,
        false, PARQUET_2_0);
    for (int i = FILE1_RECORDS; i < FILE1_RECORDS + FILE2_RECORDS; i++)
      writer.write(makeRecord(i, nameOf(i)));
    writer.close();

    coalesce(v2File1, v2File2);

    assertEquals(FILE1_RECORDS + FILE2_RECORDS, rowCountOf(conf, outputFile));
    assertAllRecordsInOrder(outputFile, FILE1_RECORDS + FILE2_RECORDS);
  }
}
