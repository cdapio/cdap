/*
 * Copyright © 2021 Cask Data, Inc.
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

package io.cdap.cdap.security.tools;

import com.google.inject.Guice;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.security.auth.KeyIdentifier;
import io.cdap.cdap.security.auth.KeyIdentifierCodec;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Objects;
import javax.crypto.KeyGenerator;
import org.apache.commons.cli.BasicParser;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.CommandLineParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;

/**
 * A command line tool for authentication.
 */
public class AuthenticationTool {

  private static final SecureRandom SECURE_RANDOM = new SecureRandom();
  private static final String OWNER_READ_WRITE_PERMS = "rw-------";

  public static void main(String[] args)
      throws ParseException, NoSuchAlgorithmException, IOException {
    Options options = new Options()
        .addOption(new Option("h", "help", false, "Print this usage message."))
        .addOption(new Option("g", "generateKey", true, "Generates a key and save it to a file"));

    CommandLineParser parser = new BasicParser();
    CommandLine commandLine = parser.parse(options, args);

    if (commandLine.hasOption("h") || commandLine.getOptions().length == 0) {
      printUsage(options);
      return;
    }

    if (commandLine.hasOption("g")) {
      String file = commandLine.getOptionValue("g");
      if (file == null) {
        System.out.println("Missing key file");
        printUsage(options);
        return;
      }

      Path keyFile = Paths.get(file);
      try {
        new AuthenticationTool().generateKeyFile(CConfiguration.create(), keyFile);
      } catch (FileAlreadyExistsException e) {
        System.err.println(
            "File " + keyFile + " already exists. Please specify a different file path.");
      }
      return;
    }

    printUsage(options);
  }

  /**
   * Generates a new secret key using the digest algorithm and key length configured in
   * {@code cConf} and writes the encoded {@link KeyIdentifier} to {@code keyFile} using
   * {@link StandardOpenOption#CREATE_NEW}. Creates missing parent directories if needed.
   *
   * @param cConf cluster configuration providing token digest algorithm and key length
   * @param keyFile destination path for the new key file
   * @return the generated {@link KeyIdentifier}
   * @throws IOException if the key file already exists or cannot be written
   * @throws NoSuchAlgorithmException if the configured digest algorithm is unavailable
   */
  public KeyIdentifier generateKeyFile(CConfiguration cConf, Path keyFile)
      throws IOException, NoSuchAlgorithmException {
    Objects.requireNonNull(cConf, "cConf");
    Objects.requireNonNull(keyFile, "keyFile");

    String keyAlgo = cConf.getTrimmed(Constants.Security.TOKEN_DIGEST_ALGO);
    int keyLength = cConf.getInt(Constants.Security.TOKEN_DIGEST_KEY_LENGTH);
    KeyGenerator keyGenerator = KeyGenerator.getInstance(keyAlgo);
    keyGenerator.init(keyLength);
    KeyIdentifier keyIdentifier = new KeyIdentifier(
        keyGenerator.generateKey(), SECURE_RANDOM.nextInt(Integer.MAX_VALUE), Long.MAX_VALUE);

    Codec<KeyIdentifier> codec = Guice.createInjector(new IOModule())
        .getInstance(KeyIdentifierCodec.class);
    Path parent = keyFile.toAbsolutePath().getParent();
    if (parent != null) {
      Files.createDirectories(parent);
    }
    byte[] encodedKey = codec.encode(keyIdentifier);
    if (keyFile.getFileSystem().supportedFileAttributeViews().contains("posix")) {
      Files.createFile(keyFile, PosixFilePermissions.asFileAttribute(
          PosixFilePermissions.fromString(OWNER_READ_WRITE_PERMS)));
      Files.write(keyFile, encodedKey, StandardOpenOption.WRITE);
    } else {
      Files.write(keyFile, encodedKey, StandardOpenOption.CREATE_NEW);
    }
    return keyIdentifier;
  }

  private static void printUsage(Options options) {
    HelpFormatter helpFormatter = new HelpFormatter();
    helpFormatter.printHelp(AuthenticationTool.class.getSimpleName(), options);
  }
}
