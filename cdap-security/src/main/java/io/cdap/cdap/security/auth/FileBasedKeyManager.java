/*
 * Copyright © 2014 Cask Data, Inc.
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

package io.cdap.cdap.security.auth;

import com.google.inject.Inject;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.logging.LogSamplers;
import io.cdap.cdap.common.logging.Loggers;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.twill.common.Threads;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Maintains secret keys used to sign and validate authentication tokens by loading and watching a
 * pre-provisioned serialized secret key file. Fails closed if the key file does not exist.
 */
public class FileBasedKeyManager extends MapBackedKeyManager {

  private static final Logger LOG = LoggerFactory.getLogger(FileBasedKeyManager.class);
  private static final Logger OUTAGE_LOG =
      Loggers.sampling(LOG, LogSamplers.limitRate(TimeUnit.MINUTES.toMillis(1)));
  private static final long KEY_FILE_POLL_INTERVAL_MILLIS = TimeUnit.SECONDS.toMillis(5);

  private final Path keyFile;
  private final Codec<KeyIdentifier> keyIdentifierCodec;
  private ScheduledExecutorService scheduler;
  private long keyFileLastModified;

  /**
   * Creates a new {@link FileBasedKeyManager} that loads keys from the configured key file.
   *
   * @param conf cluster configuration
   * @param keyIdentifierCodec codec for deserializing {@link KeyIdentifier}
   */
  @Inject
  public FileBasedKeyManager(CConfiguration conf, Codec<KeyIdentifier> keyIdentifierCodec) {
    super(conf);
    this.keyFile = Paths.get(conf.get(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH));
    this.keyIdentifierCodec = keyIdentifierCodec;
  }

  @Override
  public void doInit() throws IOException {
    reloadKeyFile();

    scheduler = Executors.newSingleThreadScheduledExecutor(
        Threads.createDaemonThreadFactory("key-manager-watcher"));
    scheduler.scheduleWithFixedDelay(this::checkKeyFileChange,
        KEY_FILE_POLL_INTERVAL_MILLIS,
        KEY_FILE_POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
  }

  @Override
  public void shutDown() {
    if (scheduler != null) {
      scheduler.shutdownNow();
    }
  }

  /**
   * Reloads the secret key from the configured key file, failing if the file does not exist.
   */
  private void reloadKeyFile() throws IOException {
    try {
      long lastModified = Files.getLastModifiedTime(keyFile).toMillis();
      KeyIdentifier key = keyIdentifierCodec.decode(Files.readAllBytes(keyFile));
      allKeys.put(key.getKeyId(), key);
      this.currentKey = key;
      this.keyFileLastModified = lastModified;

      LOG.debug("Key {} read from file {}", key.getKeyId(), keyFile);
    } catch (NoSuchFileException e) {
      throw new IOException("Required security key file does not exist: " + keyFile, e);
    }
  }

  /**
   * Watches for file system changes to the key file. On file change detected, {@link
   * #reloadKeyFile()} will be called.
   */
  private void checkKeyFileChange() {
    try {
      if (keyFileLastModified != Files.getLastModifiedTime(keyFile).toMillis()) {
        reloadKeyFile();
      }
    } catch (NoSuchFileException e) {
      OUTAGE_LOG.warn("Security key file {} is missing; retaining existing keys and will retry",
          keyFile);
    } catch (Exception e) {
      OUTAGE_LOG.warn("Failed to check and reload key file. Will be retried", e);
    }
  }
}
