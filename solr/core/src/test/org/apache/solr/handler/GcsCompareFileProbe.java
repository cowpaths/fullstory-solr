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

package org.apache.solr.handler;

import org.apache.lucene.store.Directory;

/**
 * Test-only window onto {@link IndexFetcher#compareFile}, which is {@code protected static} and so
 * not reachable from tests in other packages. Used by {@code
 * org.apache.solr.storage.GCSDirectoryTest} to assert that replication can tell two different
 * GCS-backed segments apart.
 */
public final class GcsCompareFileProbe {

  private GcsCompareFileProbe() {}

  /** Whether {@code compareFile} considers the local file identical to the advertised one. */
  public static boolean equal(Directory dir, String name, Long size, Long checksum) {
    return IndexFetcher.compareFile(dir, name, size, checksum).equal;
  }

  /** Whether {@code compareFile} was able to compare checksums rather than falling back to size. */
  public static boolean checkSummed(Directory dir, String name, Long size, Long checksum) {
    return IndexFetcher.compareFile(dir, name, size, checksum).checkSummed;
  }
}
