/*
 * Copyright © 2019 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.cdap.spi.metadata;

import io.cdap.cdap.api.annotation.Beta;
import java.io.Closeable;
import java.io.IOException;
import java.util.List;

/**
 * The Storage Provider API for Metadata.
 */
@Beta
public interface MetadataStorage extends Closeable {

  /**
   * Initialization of the metadata storage. This method will be called after the constructor and
   * before any method is being called.
   *
   * @param context a context object providing interaction with the CDAP platform.
   * @throws Exception if the metadata storage failed to initialize itself
   */
  default void initialize(MetadataStorageContext context) throws Exception {
    // no-op
  }

  /**
   * Returns the name of this MetadataStorage. The name needs to match with the configuration
   * provided through {@code metadata.storage.implementation}.
   */
  String getName();

  /**
   * Create all tables or indexes required for operations.
   */
  void createIndex() throws IOException;

  /**
   * Drop all tables or indexes required for operations.
   */
  void dropIndex() throws IOException;

  /**
   * Returns whether the storage lost metadata, so that the system metadata of all entities must
   * be written again. For example, a storage can require this after it had to recreate its index.
   *
   * @return true if the system metadata must be written again; false by default
   */
  default boolean isRebuildRequired() throws IOException {
    return false;
  }

  /**
   * Records that the system metadata of all entities was written again, so that
   * {@link #isRebuildRequired()} returns false until the storage loses metadata again. A storage
   * that lost metadata while the system metadata was written keeps its record that this is
   * required.
   */
  default void markRebuilt() throws IOException {
    // no-op
  }

  /**
   * Apply the given mutation to the metadata state.
   *
   * @param mutation the mutation to perform
   * @return the change effected by this mutation
   */
  MetadataChange apply(MetadataMutation mutation, MutationOptions options) throws IOException;

  /**
   * Apply a batch of mutations to the metadata state.
   *
   * @param mutations the mutations to perform. They are applied in the order given by the
   *     list.
   * @return the changes effected by each of the mutations, in the same order as the batch of
   *     mutations.
   */
  List<MetadataChange> batch(List<? extends MetadataMutation> mutations, MutationOptions options)
      throws IOException;

  /**
   * Retrieve the metadata for an entity.
   *
   * @param read the read operation to perform
   * @return the metadata for the entity, never null.
   */
  Metadata read(Read read) throws IOException;

  /**
   * Search the metadata and return matching entities.
   *
   * @param request the search request
   * @return the result of the search, never null.
   */
  SearchResponse search(SearchRequest request) throws IOException;

  /**
   * Close the storage provider. Do not throw exceptions - this will be called when the Metadata
   * service shuts down.
   */
  @Override
  void close();
}
