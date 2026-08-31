/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.solr.storage;

import static org.apache.solr.storage.CompressingDirectory.COMPRESSION_BLOCK_SIZE;

import com.google.cloud.storage.BlobId;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.RandomAccessInput;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.ExecutorUtil;

public class GCSDirectoryTest extends SolrTestCaseJ4 {

  private static final String BUCKET = EnvUtils.getProperty("solr.gcsDirectory.bucket");

  private Storage storage;
  private BlockCache cache;
  private ExecutorService ioExec;
  private DirectBufferPool bufferPool;
  private GCSDirectory dir;
  private Path indexPath;

  /** True when {@link #storage} is the in-memory mock rather than a real bucket. */
  private boolean localMockStorage;

  @Override
  public void setUp() throws Exception {
    super.setUp();
    String factoryClass = EnvUtils.getProperty("solr.directoryFactory");
    if (factoryClass != null) {
      Class<?> clazz = Class.forName(factoryClass);
      GCSDirectoryFactory factory;
      if (GCSDirectoryFactory.class.isAssignableFrom(clazz)) {
        factory = (GCSDirectoryFactory) clazz.getDeclaredConstructor().newInstance();
        localMockStorage = factory instanceof LocalGCSDirectoryFactory;
      } else {
        factory = new LocalGCSDirectoryFactory();
        localMockStorage = true;
      }
      storage = factory.initStorage(new ModifiableSolrParams());
    } else {
      storage = new LocalGCSDirectoryFactory().initStorage(new ModifiableSolrParams());
      localMockStorage = true;
    }
    Path tmpDir = createTempDir();
    // Cache sized to hold a handful of blocks; intentionally smaller than the largest test files
    // so that cache-miss GCS reads are exercised.
    cache = new BlockCache(8L * COMPRESSION_BLOCK_SIZE, tmpDir.resolve("cache.tmp"));
    ioExec = ExecutorUtil.newMDCAwareCachedThreadPool("test-gcs-io");
    bufferPool = new DirectBufferPool(GCSDirectoryFactory.GCS_WRITE_BUFFER_SIZE, 4096, 1);
    indexPath = tmpDir.resolve("index");
    dir = newDirectory(indexPath, cache, false);
  }

  /**
   * Builds a directory of the right flavour for the configured storage: {@link LocalGCSDirectory}
   * against the in-memory mock, whose {@code FakeStorageRpc} cannot parse the locale-formatted
   * {@code Content-Range} headers the resumable-upload path emits, and a plain {@link GCSDirectory}
   * when pointed at a real bucket. Only tests that write a GCS-backed ({@code .cfs}) file open a
   * write channel at all, but those are the ones that matter here.
   */
  private GCSDirectory newDirectory(Path localPath, BlockCache blockCache, boolean useAsyncIO)
      throws IOException {
    return newDirectory(localPath, blockCache, useAsyncIO, null, null);
  }

  private GCSDirectory newDirectory(
      Path localPath,
      BlockCache blockCache,
      boolean useAsyncIO,
      GCSDirectory.BlobLifecycleCoordinator blobCoordinator,
      BlockingQueue<Runnable> registerQueue)
      throws IOException {
    if (localMockStorage) {
      return new LocalGCSDirectory(
          localPath,
          BUCKET,
          storage,
          blockCache,
          ioExec,
          useAsyncIO,
          bufferPool,
          blobCoordinator,
          registerQueue);
    }
    return new GCSDirectory(
        localPath,
        BUCKET,
        storage,
        blockCache,
        new java.util.concurrent.Semaphore(Integer.MAX_VALUE),
        ioExec,
        useAsyncIO,
        bufferPool,
        blobCoordinator,
        registerQueue);
  }

  /**
   * Records registrations in memory and never deletes. A coordinator has to be present for {@link
   * GCSDirectory#sync} to move a written blob from {@code pendingWrites} into {@code batched},
   * which is what {@code ensureCanRead} consults before serving a GCS-backed file.
   */
  private static final class RecordingBlobLifecycleCoordinator
      implements GCSDirectory.BlobLifecycleCoordinator {
    @Override
    public void registerBatch(UUID segUUID, Collection<UUID> blobUUIDs) {}

    @Override
    public Collection<BlobId> release(UUID segUUID, String bucket) {
      return List.of();
    }
  }

  @Override
  public void tearDown() throws Exception {
    dir.close();
    cache.close();
    storage.close();
    ExecutorUtil.shutdownAndAwaitTermination(ioExec);
    super.tearDown();
  }

  /**
   * Deterministic sweep of raw-data sizes at 0, ±1 around each compression-block boundary up to
   * several blocks, and ±1 around the GCS write-buffer boundary. With random (incompressible) data
   * the compressed size closely tracks the raw size, so this also exercises the region where
   * compressed data crosses a GCS buffer flush.
   */
  public void testRoundTripAtBlockBoundaries() throws IOException {
    int buf = GCSDirectoryFactory.GCS_WRITE_BUFFER_SIZE;
    int[] sizes = {
      0,
      1,
      COMPRESSION_BLOCK_SIZE - 1,
      COMPRESSION_BLOCK_SIZE,
      COMPRESSION_BLOCK_SIZE + 1,
      2 * COMPRESSION_BLOCK_SIZE - 1,
      2 * COMPRESSION_BLOCK_SIZE,
      2 * COMPRESSION_BLOCK_SIZE + 1,
      5 * COMPRESSION_BLOCK_SIZE - 1,
      5 * COMPRESSION_BLOCK_SIZE,
      5 * COMPRESSION_BLOCK_SIZE + 1,
      buf - 1,
      buf,
      buf + 1,
    };
    // ".dat" is local-only; ".cfs" is GCS-backed (see GCSDirectory.isGcsBacked), so both
    // suffixes are swept to give the GCS write path the same boundary coverage as the local one.
    for (String suffix : new String[] {".dat", ".cfs"}) {
      for (int size : sizes) {
        byte[] data = randomBytes(size);
        String name = "_b" + size + suffix;
        writeFile(name, data);
        assertArrayEquals("data mismatch at size=" + size + suffix, data, readFile(name, size));
        assertEquals("fileLength mismatch at size=" + size + suffix, size, dir.fileLength(name));
        dir.deleteFile(name);
      }
    }
  }

  /**
   * Randomized file size to exercise variation in where compressed blocks happen to fall relative
   * to GCS write-buffer boundaries — not controllable deterministically since it depends on the
   * compressed block sizes produced by LZ4.
   */
  public void testRandomSizeRoundTrip() throws IOException {
    int size =
        COMPRESSION_BLOCK_SIZE + random().nextInt(2 * GCSDirectoryFactory.GCS_WRITE_BUFFER_SIZE);
    byte[] data = randomBytes(size);
    writeFile("_rand.dat", data);
    assertArrayEquals(data, readFile("_rand.dat", size));
    assertEquals(size, dir.fileLength("_rand.dat"));
  }

  /**
   * A GCS-backed file replicates as its small local offset file, not as its logical content, so the
   * length the raw view reports must be the size of that local file — the same number {@code
   * rawDir.openInput(...).length()} yields, and the same number of bytes {@code
   * ReplicationHandler.DirectoryFileStream.write()} will stream out of it.
   *
   * <p>Regression test for the PULL-replica stall: {@code GCSIndexOutput.getBytesWritten()} used to
   * report the GCS blob's compressed byte count here, which is precisely the bytes that are
   * <em>not</em> on local disk. The leader then advertised (and tried to send) far more bytes than
   * the file held, hit EOF, and truncated the response.
   */
  public void testRawViewLengthMatchesLocalFile() throws IOException {
    int size = 3 * COMPRESSION_BLOCK_SIZE + 7;
    byte[] data = randomBytes(size);
    String name = "_1.cfs";
    writeFile(name, data);

    long onDisk = Files.size(indexPath.resolve(name));
    assertTrue(
        "expected a GCS-backed offset file much smaller than the logical content, got " + onDisk,
        onDisk < size);

    Directory rawDir = GCSDirectory.rawDirectoryView(dir);
    assertEquals(
        "raw fileLength must be the local offset file size", onDisk, rawDir.fileLength(name));
    try (IndexInput in = rawDir.openInput(name, IOContext.READONCE)) {
      assertEquals(
          "raw fileLength must agree with the input it is paired with",
          in.length(),
          rawDir.fileLength(name));
    }
    // the logical view is unaffected
    assertEquals(size, dir.fileLength(name));
  }

  /**
   * The replication path in miniature: read a GCS-backed file through the source's raw view, write
   * those exact bytes into a second directory through <em>its</em> raw view — which routes to
   * {@code GCSIndexOutputDirect}, registering the blob UUID parsed out of the trailer instead of
   * re-uploading — then read the file back through the destination's logical view.
   */
  public void testRawCopyRoundTripBetweenDirectories() throws IOException {
    int size = 3 * COMPRESSION_BLOCK_SIZE + 7;
    byte[] data = randomBytes(size);
    String name = "_2.cfs";
    writeFile(name, data);

    Path destDir = createTempDir();
    // A separate block cache, so the destination cannot be served by blocks the writer pre-warmed:
    // its reads have to come back out of the blob.
    try (BlockCache destCache =
            new BlockCache(8L * COMPRESSION_BLOCK_SIZE, destDir.resolve("cache.tmp"));
        GCSDirectory dest =
            newDirectory(
                destDir.resolve("index"),
                destCache,
                false,
                new RecordingBlobLifecycleCoordinator(),
                new LinkedBlockingQueue<>())) {
      byte[] raw;
      try (IndexInput in = GCSDirectory.rawDirectoryView(dir).openInput(name, IOContext.READONCE)) {
        raw = new byte[(int) in.length()];
        in.readBytes(raw, 0, raw.length);
      }
      try (IndexOutput out =
          GCSDirectory.rawDirectoryView(dest).createOutput(name, IOContext.DEFAULT)) {
        out.writeBytes(raw, 0, raw.length);
      }
      // IndexFetcher.DirectoryFile.sync() does this; it is what promotes the blob UUID parsed out
      // of the received trailer into `batched`, so the file becomes readable.
      dest.sync(List.of(name));

      assertEquals(size, dest.fileLength(name));
      assertArrayEquals(data, readFileFrom(dest, name, size));
    }
  }

  public void testListAll() throws IOException {
    writeFile("_a.dat", randomBytes(random().nextInt(COMPRESSION_BLOCK_SIZE) + 1));
    writeFile("_b.dat", randomBytes(random().nextInt(COMPRESSION_BLOCK_SIZE) + 1));
    String[] names = dir.listAll();
    Arrays.sort(names);
    assertArrayEquals(new String[] {"_a.dat", "_b.dat"}, names);
  }

  public void testDeleteFile() throws IOException {
    writeFile("_todelete.dat", randomBytes(random().nextInt(COMPRESSION_BLOCK_SIZE) + 1));
    assertEquals(1, dir.listAll().length);
    dir.deleteFile("_todelete.dat");
    assertEquals(0, dir.listAll().length);
  }

  public void testRename() throws IOException {
    int size = random().nextInt(3 * COMPRESSION_BLOCK_SIZE) + 1;
    byte[] data = randomBytes(size);
    writeFile("_before.dat", data);
    dir.rename("_before.dat", "_after.dat");
    assertFalse(Arrays.asList(dir.listAll()).contains("_before.dat"));
    assertArrayEquals(data, readFile("_after.dat", size));
  }

  /** Spot-check random-access reads at arbitrary byte positions across blocks. */
  public void testRandomAccess() throws IOException {
    int size = 2 * COMPRESSION_BLOCK_SIZE + random().nextInt(3 * COMPRESSION_BLOCK_SIZE) + 1;
    byte[] data = randomBytes(size);
    writeFile("_random.dat", data);
    try (IndexInput in = dir.openInput("_random.dat", IOContext.DEFAULT)) {
      RandomAccessInput rai = in.randomAccessSlice(0, in.length());
      for (int i = 0; i < 200; i++) {
        int pos = random().nextInt(size);
        assertEquals("byte mismatch at pos " + pos, data[pos], rai.readByte(pos));
      }
    }
  }

  /** Second open of the same file should read identically (exercises shared pendingNodes). */
  public void testReopenFile() throws IOException {
    int size = COMPRESSION_BLOCK_SIZE + random().nextInt(2 * COMPRESSION_BLOCK_SIZE) + 1;
    byte[] data = randomBytes(size);
    writeFile("_reopen.dat", data);
    assertArrayEquals(data, readFile("_reopen.dat", size));
    assertArrayEquals(data, readFile("_reopen.dat", size));
  }

  /**
   * Verifies that getChecksum() tracks uncompressed bytes correctly: write a codec header + data +
   * footer, then confirm CodecUtil.checksumEntireFile() passes on read-back.
   */
  public void testChecksumRoundTrip() throws IOException {
    int dataSize = random().nextInt(3 * COMPRESSION_BLOCK_SIZE) + 1;
    try (IndexOutput out = dir.createOutput("_checksum.dat", IOContext.DEFAULT)) {
      CodecUtil.writeHeader(out, "TestCodec", 1);
      out.writeBytes(randomBytes(dataSize), 0, dataSize);
      CodecUtil.writeFooter(out);
    }
    try (IndexInput in = dir.openInput("_checksum.dat", IOContext.DEFAULT)) {
      CodecUtil.checksumEntireFile(in); // throws CorruptIndexException on mismatch
    }
  }

  /** Async write path smoke check. */
  public void testAsyncWriteRoundTrip() throws IOException {
    int size = COMPRESSION_BLOCK_SIZE + random().nextInt(4 * COMPRESSION_BLOCK_SIZE) + 1;
    GCSDirectory asyncDir = newDirectory(createTempDir().resolve("async-index"), cache, true);
    try {
      byte[] data = randomBytes(size);
      try (IndexOutput out = asyncDir.createOutput("_async.dat", IOContext.DEFAULT)) {
        out.writeBytes(data, 0, data.length);
      }
      assertArrayEquals(data, readFileFrom(asyncDir, "_async.dat", size));
    } finally {
      asyncDir.close();
    }
  }

  /**
   * Directly tests the unclosedStreams accumulation hypothesis by bypassing GCSDirectory entirely
   * and probing GrpcStorageImpl internals.
   *
   * <p>The hypothesis: gRPC's blocking server-streaming iterator calls {@code request(MAX_VALUE)}
   * upfront, so GCS streams the entire object. On the first {@code iter.next()} call,
   * waitAndDrain() processes ALL already-queued tasks, parsing every received ReadObjectResponse
   * (adding each to unclosedStreams). After consuming only the first response, seeking away cancels
   * the stream — leaving all pre-parsed extras stuck.
   *
   * <p>The test directly opens a ReadChannel, reads a tiny amount, checks unclosedStreams before
   * and after close to distinguish two cases:
   *
   * <ul>
   *   <li>If entries appear after read but before close → pre-parsing is happening; they are stuck
   *       until the Storage is closed (confirming the accumulation mechanism).
   *   <li>If entries appear then disappear on channel close → close() drains them (original
   *       supply()-close fix would have been sufficient).
   *   <li>If entries never appear → parse() is fully lazy (no accumulation regardless of seeks).
   * </ul>
   *
   * <p>Run with -Psolr.directoryFactory=org.apache.solr.storage.ADCGCSDirectoryFactory and a bucket
   * containing at least one object larger than 2 MB (a few gRPC response chunks). Skipped
   * automatically when zero-copy is not active.
   */
  public void testUnclosedStreamsDirectProbe() throws Exception {
    // ---- resolve unclosedStreams via reflection ----
    Field rclmField;
    try {
      rclmField = storage.getClass().getDeclaredField("responseContentLifecycleManager");
    } catch (NoSuchFieldException e) {
      System.out.println("SKIP: " + storage.getClass().getName() + " has no rclm field");
      return;
    }
    rclmField.setAccessible(true);
    Object rclm = rclmField.get(storage);
    System.out.println("rclm class: " + rclm.getClass().getName());

    Field unclosedStreamsField;
    try {
      unclosedStreamsField = rclm.getClass().getDeclaredField("unclosedStreams");
    } catch (NoSuchFieldException e) {
      System.out.println(
          "SKIP: rclm " + rclm.getClass().getName() + " has no unclosedStreams (noop path)");
      return;
    }
    unclosedStreamsField.setAccessible(true);
    @SuppressWarnings("unchecked")
    Map<Object, Object> unclosedStreams = (Map<Object, Object>) unclosedStreamsField.get(rclm);

    // ---- write a large file: enough blocks that compressed data > several gRPC chunks (2 MB ea)
    // ----
    // ~200 * 256 KB = ~50 MB compressed (incompressible random data, so ~50 MB on wire).
    // GCS returns 50 MB / 2 MB = ~25 ReadObjectResponse messages for a no-limit request.
    int blockCount = 200;
    byte[] data = randomBytes(blockCount * COMPRESSION_BLOCK_SIZE);
    writeFile("_probe.dat", data);

    System.out.println("zeroCopyReady class: " + rclm.getClass().getSimpleName());
    System.out.println("baseline unclosedStreams.size() = " + unclosedStreams.size());

    // ---- read block 0 (forces a GCS fetch since cache is cold) ----
    // We use sequential IndexInput.readByte() rather than randomAccessSlice so we can
    // observe the state right after the first GCS supply() call, before any seek.
    try (IndexInput in = dir.openInput("_probe.dat", IOContext.DEFAULT)) {
      // Read one byte at position 0; this triggers supply() for block 0 and opens a gRPC stream
      // for the entire object (no readLimit). waitAndDrain() will process ALL queued tasks.
      in.readByte();
      System.out.println(
          "After readByte(0) [block 0 fetched from GCS]: unclosedStreams.size() = "
              + unclosedStreams.size());

      // Force a second block fetch to trigger a seek (stream cancel + reopen).
      // Seek past the end of block 0.
      in.seek(2L * COMPRESSION_BLOCK_SIZE);
      in.readByte();
      System.out.println(
          "After seek+readByte(block 2) [stream cancelled+reopened]: unclosedStreams.size() = "
              + unclosedStreams.size());
    }
    System.out.println(
        "After IndexInput.close(): unclosedStreams.size() = " + unclosedStreams.size());

    // ---- also test ReadChannel directly (no GCSDirectory layer) ----
    // Write a raw blob that we can read with a plain ReadChannel.
    String testBlob = "unclosed-streams-probe-" + System.currentTimeMillis();
    byte[] blobData = randomBytes(10 * 1024 * 1024); // 10 MB; expect ~5 ReadObjectResponse chunks
    storage.create(
        com.google.cloud.storage.BlobInfo.newBuilder(BUCKET, testBlob).build(), blobData);
    try {
      System.out.println("-- direct ReadChannel probe (10 MB blob) --");
      int before = unclosedStreams.size();

      com.google.cloud.ReadChannel ch =
          storage.reader(com.google.cloud.storage.BlobId.of(BUCKET, testBlob));
      ch.setChunkSize(3098);
      ch.seek(0);
      java.nio.ByteBuffer tiny = java.nio.ByteBuffer.allocate(1024);
      ch.read(tiny);
      System.out.println(
          "After 1 KB read (no seek yet): unclosedStreams.size() = "
              + unclosedStreams.size()
              + "  (delta="
              + (unclosedStreams.size() - before)
              + ")");

      ch.seek(9 * 1024 * 1024); // seek near end — cancels old stream
      ch.read(tiny.clear());
      System.out.println(
          "After seek+read (stream cancelled): unclosedStreams.size() = "
              + unclosedStreams.size()
              + "  (delta="
              + (unclosedStreams.size() - before)
              + ")");

      ch.close();
      System.out.println(
          "After ch.close(): unclosedStreams.size() = "
              + unclosedStreams.size()
              + "  (delta="
              + (unclosedStreams.size() - before)
              + ")");
    } finally {
      storage.delete(com.google.cloud.storage.BlobId.of(BUCKET, testBlob));
    }
  }

  /**
   * Stress reproduction for unclosedStreams accumulation.
   *
   * <p>Pattern per thread: seek → read small amount (opens gRPC stream, window opens) → sleep (gRPC
   * I/O thread pre-parses more responses into unclosedStreams) → seek again (cancels stream,
   * leaving pre-parsed entries permanently stuck). Repeat with many concurrent threads.
   *
   * <p>Run with -Psolr.directoryFactory=org.apache.solr.storage.ADCGCSDirectoryFactory and a real
   * bucket. Skipped automatically when not using gRPC storage.
   */
  public void testUnclosedStreamsStress() throws Exception {
    Field rclmField;
    try {
      rclmField = storage.getClass().getDeclaredField("responseContentLifecycleManager");
    } catch (NoSuchFieldException e) {
      System.out.println("SKIP: " + storage.getClass().getName() + " has no rclm field");
      return;
    }
    rclmField.setAccessible(true);
    Object rclm = rclmField.get(storage);
    Field unclosedStreamsField;
    try {
      unclosedStreamsField = rclm.getClass().getDeclaredField("unclosedStreams");
    } catch (NoSuchFieldException e) {
      System.out.println("SKIP: noop rclm (zero-copy not active)");
      return;
    }
    unclosedStreamsField.setAccessible(true);
    @SuppressWarnings("unchecked")
    Map<Object, Object> unclosedStreams = (Map<Object, Object>) unclosedStreamsField.get(rclm);

    // 50 MB: ~25 gRPC response messages at 2 MB each — enough to pre-parse several per sleep window
    int blobBytes = 50 * 1024 * 1024;
    String blobName = "unclosed-streams-stress-" + System.currentTimeMillis();
    storage.create(
        com.google.cloud.storage.BlobInfo.newBuilder(BUCKET, blobName).build(),
        randomBytes(blobBytes));

    try {
      int numThreads = 16;
      long runMillis = 2 * 60 * 1000L;
      long deadline = System.currentTimeMillis() + runMillis;
      AtomicInteger maxUnclosed = new AtomicInteger(0);
      CountDownLatch done = new CountDownLatch(numThreads);
      ExecutorService exec = Executors.newFixedThreadPool(numThreads);

      for (int t = 0; t < numThreads; t++) {
        exec.submit(
            () -> {
              ThreadLocalRandom rng = ThreadLocalRandom.current();
              com.google.cloud.ReadChannel ch =
                  storage.reader(com.google.cloud.storage.BlobId.of(BUCKET, blobName));
              try {
                ByteBuffer buf = ByteBuffer.allocate(4096);
                while (System.currentTimeMillis() < deadline) {
                  // Stay well away from EOF so the stream has many remaining messages
                  long pos = rng.nextLong(blobBytes / 2);
                  ch.seek(pos);
                  buf.clear();
                  ch.read(buf); // opens gRPC stream, consumes first response, opens flow window

                  // Let gRPC I/O thread pre-parse more responses while we sleep
                  Thread.sleep(rng.nextInt(50, 150));

                  int cur = unclosedStreams.size();
                  int prev = maxUnclosed.getAndUpdate(m -> Math.max(m, cur));
                  if (cur > prev) {
                    System.out.printf(
                        "[%5.1fs] new peak unclosedStreams.size() = %d%n",
                        (System.currentTimeMillis() - (deadline - runMillis)) / 1000.0, cur);
                  }
                  // Next seek will cancel this stream, leaving pre-parsed entries stuck
                }
              } catch (Exception e) {
                System.err.println("stress thread error: " + e);
              } finally {
                try {
                  ch.close();
                } catch (Exception ignored) {
                }
                done.countDown();
              }
            });
      }

      // Reporter thread: print current size every 5 s
      Thread reporter =
          new Thread(
              () -> {
                try {
                  while (!Thread.currentThread().isInterrupted()
                      && System.currentTimeMillis() < deadline) {
                    Thread.sleep(5000);
                    System.out.printf(
                        "[%5.1fs] unclosedStreams.size() = %d  (peak=%d)%n",
                        (System.currentTimeMillis() - (deadline - runMillis)) / 1000.0,
                        unclosedStreams.size(),
                        maxUnclosed.get());
                  }
                } catch (InterruptedException ignored) {
                }
              });
      reporter.setDaemon(true);
      reporter.start();

      done.await();
      reporter.interrupt();
      ExecutorUtil.shutdownAndAwaitTermination(exec);
      System.out.println("Peak unclosedStreams.size()   = " + maxUnclosed.get());
      System.out.println("Final unclosedStreams.size()  = " + unclosedStreams.size());

      Thread.sleep(5000);
      System.out.println("Final2 unclosedStreams.size() = " + unclosedStreams.size());

      storage.delete(com.google.cloud.storage.BlobId.of(BUCKET, blobName));
      storage.close();
      Thread.sleep(5000);
      System.out.println("After storage.close()         = " + unclosedStreams.size());
    } finally {
      // best-effort cleanup in case the block above threw before delete
      try {
        storage.delete(com.google.cloud.storage.BlobId.of(BUCKET, blobName));
      } catch (Exception ignored) {
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Blob lifecycle across directories (TLOG leader -> PULL follower replication)
  // ---------------------------------------------------------------------------

  /**
   * In-memory stand-in for the shared blob-lifecycle store, with the same contract as {@link
   * ZkBlobLifecycleCoordinator}: a set of holder refIds and a blob manifest per segment UUID, and
   * the blobs are only handed back for deletion when the last holder releases.
   */
  private static final class TestBlobStore {
    private final Map<UUID, Set<UUID>> refs = new HashMap<>();
    private final Map<UUID, Set<UUID>> manifests = new HashMap<>();
    private final AtomicInteger registerCalls = new AtomicInteger();
    private final AtomicInteger releaseCalls = new AtomicInteger();

    /** A coordinator for one directory; each gets its own refId, as each replica does. */
    private GCSDirectory.BlobLifecycleCoordinator coordinator() {
      UUID refId = UUID.randomUUID();
      return new GCSDirectory.BlobLifecycleCoordinator() {
        @Override
        public void registerBatch(UUID segUUID, Collection<UUID> blobUUIDs) {
          synchronized (TestBlobStore.this) {
            registerCalls.incrementAndGet();
            manifests.computeIfAbsent(segUUID, (k) -> new HashSet<>()).addAll(blobUUIDs);
            refs.computeIfAbsent(segUUID, (k) -> new HashSet<>()).add(refId);
          }
        }

        @Override
        public Collection<BlobId> release(UUID segUUID, String bucket) {
          synchronized (TestBlobStore.this) {
            releaseCalls.incrementAndGet();
            Set<UUID> holders = refs.get(segUUID);
            if (holders == null || !holders.remove(refId) || !holders.isEmpty()) {
              return List.of();
            }
            refs.remove(segUUID);
            Set<UUID> manifest = manifests.remove(segUUID);
            if (manifest == null) {
              return List.of();
            }
            List<BlobId> ids = new ArrayList<>(manifest.size());
            for (UUID blobUUID : manifest) {
              ids.add(BlobId.of(bucket, blobUUID.toString()));
            }
            return ids;
          }
        }
      };
    }

    private synchronized int refCount(UUID segUUID) {
      Set<UUID> holders = refs.get(segUUID);
      return holders == null ? 0 : holders.size();
    }
  }

  /**
   * Reproduces Bug B: {@code IndexFetcher} installs a fetched segment into the live index directory
   * with {@code DirectoryFactory.move()}, which routes to {@link GCSDirectory#discover}, and then
   * opens an {@code IndexWriter} over that directory — which reads the {@code .cfs} back. Nothing
   * sync's the live index directory in between, so the read has to work without one.
   */
  public void testMovedInFileIsReadableWithoutSync() throws IOException {
    int size = 3 * COMPRESSION_BLOCK_SIZE + 7;
    byte[] data = randomBytes(size);
    String name = "_2.cfs";
    writeFile(name, data);
    dir.sync(List.of(name));

    TestBlobStore store = new TestBlobStore();
    Path destRoot = createTempDir();
    BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>();
    try (BlockCache destCache =
            new BlockCache(8L * COMPRESSION_BLOCK_SIZE, destRoot.resolve("cache.tmp"));
        GCSDirectory dest =
            newDirectory(destRoot.resolve("index"), destCache, false, store.coordinator(), queue)) {
      moveIn(indexPath, dest, destRoot.resolve("index"), name);
      drain(queue);

      assertEquals(size, dest.fileLength(name));
      assertArrayEquals(data, readFileFrom(dest, name, size));
    }
  }

  /**
   * Same for the download path: {@code IndexFetcher.DirectoryFile} writes received bytes through
   * the raw view, and a read can reach the file before {@code sync()} does.
   */
  public void testDownloadedFileIsReadableBeforeSync() throws IOException {
    int size = 3 * COMPRESSION_BLOCK_SIZE + 7;
    byte[] data = randomBytes(size);
    String name = "_2.cfs";
    writeFile(name, data);
    dir.sync(List.of(name));

    TestBlobStore store = new TestBlobStore();
    Path destRoot = createTempDir();
    BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>();
    try (BlockCache destCache =
            new BlockCache(8L * COMPRESSION_BLOCK_SIZE, destRoot.resolve("cache.tmp"));
        GCSDirectory dest =
            newDirectory(destRoot.resolve("index"), destCache, false, store.coordinator(), queue)) {
      copyRaw(dir, dest, name);
      // deliberately no dest.sync(name)
      assertEquals(size, dest.fileLength(name));
      assertArrayEquals(data, readFileFrom(dest, name, size));
    }
  }

  /**
   * Reproduces Bug A on the aborted-fetch path: a download that is deleted before it is sync'd
   * (what {@code IndexFetcher.FileFetcher.cleanup()} does on failure) must not take the sender's
   * blob with it — the offset file names a blob the sender uploaded and still reads from.
   */
  public void testDeletingUnsyncedDownloadKeepsSharedBlob() throws IOException {
    int size = 3 * COMPRESSION_BLOCK_SIZE + 7;
    byte[] data = randomBytes(size);
    String name = "_2.cfs";
    writeFile(name, data);
    dir.sync(List.of(name));
    UUID blobUUID = blobUUIDOf(indexPath.resolve(name));

    TestBlobStore store = new TestBlobStore();
    Path destRoot = createTempDir();
    BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>();
    try (BlockCache destCache =
            new BlockCache(8L * COMPRESSION_BLOCK_SIZE, destRoot.resolve("cache.tmp"));
        GCSDirectory dest =
            newDirectory(destRoot.resolve("index"), destCache, false, store.coordinator(), queue)) {
      copyRaw(dir, dest, name);
      dest.deleteFile(name);
      drain(queue);
    }

    assertNotNull(
        "receiver deleted a blob it did not upload",
        storage.get(BlobId.of(BUCKET, blobUUID.toString())));
    // and the sender can still serve the file from a cold cache, i.e. out of the blob itself
    assertArrayEquals(data, readWithColdCache(indexPath, name, size));
  }

  /**
   * The full contract across a fetch-then-cleanup cycle: a moved-in file takes a reference, and
   * dropping it releases that reference rather than deleting the blob. Only when the last holder
   * releases does the blob actually go away.
   */
  public void testMovedInFileIsRefCountedNotDestroyed() throws IOException {
    int size = 3 * COMPRESSION_BLOCK_SIZE + 7;
    byte[] data = randomBytes(size);
    String name = "_2.cfs";

    TestBlobStore store = new TestBlobStore();
    Path leaderRoot = createTempDir();
    Path followerRoot = createTempDir();
    Path leaderIndex = leaderRoot.resolve("index");
    Path followerIndex = followerRoot.resolve("index");
    BlockingQueue<Runnable> leaderQueue = new LinkedBlockingQueue<>();
    BlockingQueue<Runnable> followerQueue = new LinkedBlockingQueue<>();
    try (BlockCache leaderCache =
            new BlockCache(8L * COMPRESSION_BLOCK_SIZE, leaderRoot.resolve("cache.tmp"));
        BlockCache followerCache =
            new BlockCache(8L * COMPRESSION_BLOCK_SIZE, followerRoot.resolve("cache.tmp"));
        GCSDirectory leader =
            newDirectory(leaderIndex, leaderCache, false, store.coordinator(), leaderQueue);
        GCSDirectory follower =
            newDirectory(followerIndex, followerCache, false, store.coordinator(), followerQueue)) {
      try (IndexOutput out = leader.createOutput(name, IOContext.DEFAULT)) {
        out.writeBytes(data, 0, data.length);
      }
      leader.sync(List.of(name));
      drain(leaderQueue);

      UUID blobUUID = blobUUIDOf(leaderIndex.resolve(name));
      UUID segUUID = segUUIDOf(leaderIndex.resolve(name));
      assertEquals(1, store.refCount(segUUID));

      moveIn(leaderIndex, follower, followerIndex, name);
      drain(followerQueue);

      assertEquals("receiver did not take a reference", 2, store.refCount(segUUID));
      assertArrayEquals(data, readFileFrom(follower, name, size));

      follower.deleteFile(name);
      drain(followerQueue);
      assertEquals(1, store.refCount(segUUID));
      assertNotNull(
          "receiver deleted a blob the sender still references",
          storage.get(BlobId.of(BUCKET, blobUUID.toString())));
      assertArrayEquals(data, readWithColdCache(leaderIndex, name, size));

      // last holder out drops the blob
      leader.deleteFile(name);
      drain(leaderQueue);
      assertEquals(0, store.refCount(segUUID));
      assertNull(storage.get(BlobId.of(BUCKET, blobUUID.toString())));
      assertEquals(store.registerCalls.get(), store.releaseCalls.get());
    }
  }

  /** A blob that really is unknown reports that, rather than claiming a pending delete. */
  public void testUnknownBlobIsNotReportedAsPendingDelete() throws IOException {
    int size = 3 * COMPRESSION_BLOCK_SIZE + 7;
    byte[] data = randomBytes(size);
    String name = "_2.cfs";
    writeFile(name, data);
    dir.sync(List.of(name));

    TestBlobStore store = new TestBlobStore();
    Path destRoot = createTempDir();
    Path destIndex = destRoot.resolve("index");
    BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>();
    try (BlockCache destCache =
            new BlockCache(8L * COMPRESSION_BLOCK_SIZE, destRoot.resolve("cache.tmp"));
        GCSDirectory dest = newDirectory(destIndex, destCache, false, store.coordinator(), queue)) {
      // an offset file that no path in this directory ever recorded
      Files.copy(indexPath.resolve(name), destIndex.resolve(name));
      NoSuchFileException e =
          expectThrows(NoSuchFileException.class, () -> dest.openInput(name, IOContext.DEFAULT));
      assertTrue(e.getMessage(), e.getMessage().contains("unknown GCS blob"));
    }
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  /** Runs everything currently queued for the node-level register/delete drain thread. */
  private static void drain(BlockingQueue<Runnable> queue) {
    Runnable task;
    while ((task = queue.poll()) != null) {
      task.run();
    }
  }

  /** Copies the raw offset file, as {@code IndexFetcher.DirectoryFile} does on the receive side. */
  private static void copyRaw(GCSDirectory from, GCSDirectory to, String name) throws IOException {
    byte[] raw;
    try (IndexInput in = GCSDirectory.rawDirectoryView(from).openInput(name, IOContext.READONCE)) {
      raw = new byte[(int) in.length()];
      in.readBytes(raw, 0, raw.length);
    }
    try (IndexOutput out =
        GCSDirectory.rawDirectoryView(to).createOutput(name, IOContext.DEFAULT)) {
      out.writeBytes(raw, 0, raw.length);
    }
  }

  /**
   * Installs an offset file into {@code to} the way {@code DirectoryFactory.move()} does: the file
   * appears on disk without going through {@code createOutput}, then {@code discover()} is told
   * about it.
   */
  private static void moveIn(Path fromDir, GCSDirectory to, Path toDir, String name)
      throws IOException {
    Files.copy(fromDir.resolve(name), toDir.resolve(name));
    to.discover(name);
  }

  /**
   * Installs {@code name} into a brand-new directory with a brand-new block cache and reads it back
   * there, so every byte has to come out of the GCS blob rather than a warm cache — the read that a
   * surviving-but-deleted blob fails.
   */
  private byte[] readWithColdCache(Path sourceIndexDir, String name, int length)
      throws IOException {
    Path coldRoot = createTempDir();
    Path coldIndex = coldRoot.resolve("index");
    BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>();
    try (BlockCache coldCache =
            new BlockCache(8L * COMPRESSION_BLOCK_SIZE, coldRoot.resolve("cache.tmp"));
        GCSDirectory cold =
            newDirectory(coldIndex, coldCache, false, new TestBlobStore().coordinator(), queue)) {
      moveIn(sourceIndexDir, cold, coldIndex, name);
      drain(queue);
      return readFileFrom(cold, name, length);
    }
  }

  private static UUID blobUUIDOf(Path offsetFile) throws IOException {
    return uuidAt(offsetFile, 4);
  }

  private static UUID segUUIDOf(Path offsetFile) throws IOException {
    return uuidAt(offsetFile, 20);
  }

  /** Decodes a UUID at {@code offset} within the 60-byte GCS trailer at the end of the file. */
  private static UUID uuidAt(Path offsetFile, int offset) throws IOException {
    byte[] all = Files.readAllBytes(offsetFile);
    ByteBuffer trailer =
        ByteBuffer.wrap(all, all.length - 60, 60).order(ByteOrder.LITTLE_ENDIAN).slice();
    trailer.order(ByteOrder.LITTLE_ENDIAN);
    return new UUID(trailer.getLong(offset), trailer.getLong(offset + 8));
  }

  private void writeFile(String name, byte[] data) throws IOException {
    try (IndexOutput out = dir.createOutput(name, IOContext.DEFAULT)) {
      out.writeBytes(data, 0, data.length);
    }
    if (random().nextBoolean()) {
      dir.sync(List.of(name));
    }
  }

  private byte[] readFile(String name, int length) throws IOException {
    return readFileFrom(dir, name, length);
  }

  private static byte[] readFileFrom(GCSDirectory d, String name, int length) throws IOException {
    byte[] result = new byte[length];
    try (IndexInput in = d.openInput(name, IOContext.DEFAULT)) {
      in.readBytes(result, 0, length);
    }
    return result;
  }

  private byte[] randomBytes(int len) {
    byte[] b = new byte[len];
    random().nextBytes(b);
    return b;
  }
}
