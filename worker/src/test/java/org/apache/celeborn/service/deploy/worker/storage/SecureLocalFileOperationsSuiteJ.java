/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.celeborn.service.deploy.worker.storage;

import static org.junit.Assert.*;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class SecureLocalFileOperationsSuiteJ {
  @Rule public final TemporaryFolder temp = new TemporaryFolder();

  @Test
  public void createAndReopenBelowConfiguredRoot() throws IOException {
    Path root = temp.getRoot().toPath().resolve("working");
    Path data = root.resolve("app-1/0/data");
    SecureLocalFileOperations.FileIdentity owner =
        SecureLocalFileOperations.createDataFile(root, data);
    try (FileChannel channel = SecureLocalFileOperations.openFile(root, data, owner)) {
      channel.write(ByteBuffer.wrap(new byte[] {1, 2, 3}));
    }
    assertThrows(
        FileAlreadyExistsException.class,
        () -> SecureLocalFileOperations.createDataFile(root, data));
    assertArrayEquals(new byte[] {1, 2, 3}, Files.readAllBytes(data));
    Path index = data.resolveSibling("data.index");
    SecureLocalFileOperations.FileIdentity indexOwner =
        SecureLocalFileOperations.createIndexFile(root, index);
    try (FileChannel channel = SecureLocalFileOperations.openFile(root, index, indexOwner)) {
      channel.write(ByteBuffer.wrap(new byte[] {4}));
    }
    assertThrows(
        FileAlreadyExistsException.class,
        () -> SecureLocalFileOperations.createIndexFile(root, index));
    SecureLocalFileOperations.deleteFile(root, data, owner);
    SecureLocalFileOperations.deleteFile(root, data, owner);
    assertThrows(
        NoSuchFileException.class, () -> SecureLocalFileOperations.openFile(root, data, owner));
    assertArrayEquals(new byte[] {4}, Files.readAllBytes(index));
  }

  @Test
  public void aDifferentEmptyFileCannotTakeOverTheReservation() throws IOException {
    Path root = temp.newFolder("disk").toPath();
    Path file = root.resolve("app/0/data");
    SecureLocalFileOperations.FileIdentity owner =
        SecureLocalFileOperations.createDataFile(root, file);
    Path original = Files.move(file, file.resolveSibling("original"));
    Files.createFile(file);
    Files.setLastModifiedTime(file, Files.getLastModifiedTime(original));

    assertThrows(IOException.class, () -> SecureLocalFileOperations.openFile(root, file, owner));
    SecureLocalFileOperations.deleteFile(root, file, owner);
    assertTrue(Files.isRegularFile(file));
  }

  @Test
  public void parallelWritersCanCreatePartitionsInANewShuffle() throws Exception {
    Path root = temp.newFolder("disk").toPath();
    ExecutorService writers = Executors.newFixedThreadPool(4);
    CountDownLatch start = new CountDownLatch(1);
    List<Future<Path>> files = new ArrayList<>();
    try {
      for (int i = 0; i < 4; i++) {
        Path file = root.resolve("app/0/part-" + i);
        files.add(
            writers.submit(
                () -> {
                  start.await();
                  SecureLocalFileOperations.createDataFile(root, file);
                  return file;
                }));
      }
      start.countDown();
      for (Future<Path> file : files) {
        assertTrue(Files.isRegularFile(file.get(30, TimeUnit.SECONDS)));
      }
    } finally {
      writers.shutdownNow();
    }
  }

  @Test
  public void shuffleDirectoryInheritsSetgidFromItsApplication() throws IOException {
    Path root = temp.newFolder("disk").toPath();
    assumeTrue("Linux".equals(System.getProperty("os.name")));
    Files.setAttribute(root, "unix:mode", 0700);
    Path app = Files.createDirectory(root.resolve("app"));
    Files.setAttribute(app, "unix:mode", 02750);

    Path data = app.resolve("0/data");
    SecureLocalFileOperations.createDataFile(root, data);

    Path shuffle = data.getParent();
    int mode = (int) Files.getAttribute(shuffle, "unix:mode");
    assertEquals(02000, mode & 02000);
    assertEquals(
        Files.getAttribute(app, "posix:group"), Files.getAttribute(shuffle, "posix:group"));
  }

  @Test
  public void createReopenAndDeleteWithoutDirectoryReadPermission() throws IOException {
    Path root = temp.newFolder("disk").toPath();
    assumeTrue(root.getFileSystem().supportedFileAttributeViews().contains("posix"));
    Path app = Files.createDirectory(root.resolve("app"));
    Path shuffle = app.resolve("0");
    Path data = shuffle.resolve("data");
    Path index = shuffle.resolve("data.index");
    try {
      Files.setPosixFilePermissions(app, PosixFilePermissions.fromString("-wx------"));
      assumeFalse("current user can still read the directory", Files.isReadable(app));
      SecureLocalFileOperations.FileIdentity owner =
          SecureLocalFileOperations.createDataFile(root, data);
      Files.setPosixFilePermissions(shuffle, PosixFilePermissions.fromString("-wx------"));
      SecureLocalFileOperations.FileIdentity indexOwner =
          SecureLocalFileOperations.createIndexFile(root, index);
      try (FileChannel channel = SecureLocalFileOperations.openFile(root, data, owner);
          FileChannel indexChannel = SecureLocalFileOperations.openFile(root, index, indexOwner)) {
        channel.write(ByteBuffer.wrap(new byte[] {5}));
        indexChannel.write(ByteBuffer.wrap(new byte[] {6}));
      }
      SecureLocalFileOperations.deleteFile(root, data, owner);
      assertFalse(Files.exists(data));
      assertArrayEquals(new byte[] {6}, Files.readAllBytes(index));
    } finally {
      Files.setPosixFilePermissions(app, PosixFilePermissions.fromString("rwx------"));
      if (Files.exists(shuffle)) {
        Files.setPosixFilePermissions(shuffle, PosixFilePermissions.fromString("rwx------"));
      }
    }
  }

  @Test
  public void configuredRootAliasIsAllowedAndChildAliasesAreRejected() throws IOException {
    Path real = temp.newFolder("disk").toPath();
    Path root = Files.createSymbolicLink(temp.getRoot().toPath().resolve("working"), real);
    Path data = root.resolve("app/0/data");
    SecureLocalFileOperations.FileIdentity owner =
        SecureLocalFileOperations.createDataFile(root, data);
    Path alias = Files.createSymbolicLink(root.resolve("alias"), root.resolve("app"));
    Path indirect = alias.resolve("0/data");
    assertThrows(
        IOException.class, () -> SecureLocalFileOperations.openFile(root, indirect, owner));
    assertThrows(
        IOException.class,
        () -> SecureLocalFileOperations.createDataFile(root, alias.resolve("1/data")));
    assertThrows(
        IOException.class, () -> SecureLocalFileOperations.deleteFile(root, indirect, owner));
    Path fileAlias = Files.createSymbolicLink(data.resolveSibling("alias"), data);
    assertThrows(
        IOException.class, () -> SecureLocalFileOperations.openFile(root, fileAlias, owner));
    assertThrows(
        IOException.class, () -> SecureLocalFileOperations.createIndexFile(root, fileAlias));
    SecureLocalFileOperations.deleteFile(root, fileAlias, owner);
    assertTrue(Files.isSymbolicLink(fileAlias));
    assertTrue(Files.isRegularFile(data));
  }
}
