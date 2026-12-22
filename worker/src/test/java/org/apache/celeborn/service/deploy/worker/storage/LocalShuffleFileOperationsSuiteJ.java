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
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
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
import org.mockito.Mockito;

public class LocalShuffleFileOperationsSuiteJ {
  @Rule public final TemporaryFolder temp = new TemporaryFolder();

  @Test
  public void createAndReopenBelowConfiguredRoot() throws IOException {
    Path root = temp.getRoot().toPath().resolve("working");
    Path data = root.resolve("app-1/0/data");
    LocalShuffleFileOperations.FileIdentity owner =
        LocalShuffleFileOperations.createDataFile(root, data);
    try (FileChannel channel = LocalShuffleFileOperations.openFile(root, data, owner)) {
      channel.write(ByteBuffer.wrap(new byte[] {1, 2, 3}));
      LocalShuffleFileOperations.closeFile(root, data, owner, channel);
    }
    assertThrows(
        FileAlreadyExistsException.class,
        () -> LocalShuffleFileOperations.createDataFile(root, data));
    assertArrayEquals(new byte[] {1, 2, 3}, Files.readAllBytes(data));
    Path index = data.resolveSibling("data.index");
    LocalShuffleFileOperations.FileIdentity indexOwner =
        LocalShuffleFileOperations.createIndexFile(root, index);
    try (FileChannel channel = LocalShuffleFileOperations.openFile(root, index, indexOwner)) {
      channel.write(ByteBuffer.wrap(new byte[] {4}));
      LocalShuffleFileOperations.closeFile(root, index, indexOwner, channel);
    }
    assertThrows(
        FileAlreadyExistsException.class,
        () -> LocalShuffleFileOperations.createIndexFile(root, index));
    LocalShuffleFileOperations.deleteFile(root, data, owner);
    LocalShuffleFileOperations.deleteFile(root, data, owner);
    assertThrows(
        NoSuchFileException.class, () -> LocalShuffleFileOperations.openFile(root, data, owner));
    assertArrayEquals(new byte[] {4}, Files.readAllBytes(index));
  }

  @Test
  public void rollbackRequiresTheSnapshotTakenBeforeClose() throws IOException {
    Path root = temp.newFolder("disk").toPath();
    Path file = root.resolve("app/0/data");
    LocalShuffleFileOperations.FileIdentity owner =
        LocalShuffleFileOperations.createDataFile(root, file);
    try (FileChannel channel = LocalShuffleFileOperations.openFile(root, file, owner)) {
      channel.write(ByteBuffer.wrap(new byte[] {1, 2, 3}));
      LocalShuffleFileOperations.closeFile(root, file, owner, channel);
    }
    LocalShuffleFileOperations.verifyFile(root, file, owner);
    // Same file key and size, but a later write must no longer be attributed to this writer.
    Files.setLastModifiedTime(
        file, FileTime.fromMillis(Files.getLastModifiedTime(file).toMillis() + 10000L));
    assertThrows(IOException.class, () -> LocalShuffleFileOperations.verifyFile(root, file, owner));
    LocalShuffleFileOperations.deleteFile(root, file, owner);
    assertTrue(Files.exists(file));
  }

  @Test
  public void closeRetriesATransientLookupBeforeReleasingTheChannel() throws IOException {
    Path root = temp.newFolder("disk").toPath();
    Path file = root.resolve("app/0/data");
    LocalShuffleFileOperations.FileIdentity owner =
        LocalShuffleFileOperations.createDataFile(root, file);
    // Make only the first lookup miss, without relying on a race with another thread.
    Path path = Mockito.mock(Path.class);
    Mockito.when(path.toAbsolutePath()).thenReturn(root.resolve("missing/data"), file);
    try (FileChannel channel = LocalShuffleFileOperations.openFile(root, file, owner)) {
      channel.write(ByteBuffer.wrap(new byte[] {1, 2, 3}));
      LocalShuffleFileOperations.closeFile(root, path, owner, channel);
      assertFalse(channel.isOpen());
    }
    assertEquals(3, LocalShuffleFileOperations.verifyFile(root, file, owner));
    LocalShuffleFileOperations.deleteFile(root, file, owner);
    assertTrue(Files.notExists(file));
  }

  @Test
  public void rollbackAfterFailedLookupsReleasesOnlyTheOriginalEmptyFile() throws IOException {
    Path root = temp.newFolder("disk").toPath();
    Path data = root.resolve("app/0/data");
    Path index = data.resolveSibling("data.index");
    for (boolean replace : new boolean[] {false, true}) {
      for (Path file : new Path[] {data, index}) {
        LocalShuffleFileOperations.FileIdentity owner =
            file.equals(data)
                ? LocalShuffleFileOperations.createDataFile(root, file)
                : LocalShuffleFileOperations.createIndexFile(root, file);
        try (FileChannel channel = LocalShuffleFileOperations.openFile(root, file, owner)) {
          assertThrows(
              NoSuchFileException.class,
              () ->
                  LocalShuffleFileOperations.closeFile(
                      root, root.resolve("missing"), owner, channel));
        }
        if (replace) {
          Files.move(file, file.resolveSibling(file.getFileName() + ".old"));
          Files.createFile(file);
        }
        LocalShuffleFileOperations.deleteFile(root, file, owner);
        assertEquals(replace, Files.exists(file));
      }
    }
  }

  @Test
  public void invalidPathOnCloseRetryIsNotATransientLookupFailure() throws IOException {
    Path root = temp.newFolder("disk").toPath();
    Path file = root.resolve("app/0/data");
    LocalShuffleFileOperations.FileIdentity owner =
        LocalShuffleFileOperations.createDataFile(root, file);
    Path path = Mockito.mock(Path.class);
    Mockito.when(path.toAbsolutePath()).thenReturn(root.resolve("missing"), root);
    try (FileChannel channel = LocalShuffleFileOperations.openFile(root, file, owner)) {
      assertThrows(
          LocalShuffleFileOperations.InvalidStoragePathException.class,
          () -> LocalShuffleFileOperations.closeFile(root, path, owner, channel));
      assertFalse(channel.isOpen());
    }
  }

  @Test
  public void rollbackAfterFailedLookupKeepsFilesCreatedInTheSameClockTick() throws IOException {
    Path root = temp.newFolder("disk").toPath();
    Path file = root.resolve("app/0/data");
    Path dir = file.getParent();
    LocalShuffleFileOperations.FileIdentity owner =
        LocalShuffleFileOperations.createDataFile(root, file);
    FileTime created = (FileTime) Files.getAttribute(file, "creationTime");
    try (FileChannel channel = LocalShuffleFileOperations.openFile(root, file, owner)) {
      channel.write(ByteBuffer.wrap(new byte[] {1, 2, 3}));
      Path hidden = Files.move(dir, dir.resolveSibling("hidden"));
      try {
        NoSuchFileException failure =
            assertThrows(
                NoSuchFileException.class,
                () -> LocalShuffleFileOperations.closeFile(root, file, owner, channel));
        assertEquals(1, failure.getSuppressed().length);
        assertTrue(failure.getSuppressed()[0] instanceof NoSuchFileException);
      } finally {
        Files.move(hidden, dir);
      }
      assertFalse(channel.isOpen());
    }
    // A replacement can reuse the key and birth time while its write lands one tick later.
    Files.setLastModifiedTime(file, FileTime.fromMillis(created.toMillis() + 1));
    LocalShuffleFileOperations.deleteFile(root, file, owner);
    assertTrue(Files.exists(file));
  }

  @Test
  public void interruptedWriteKeepsThePartialFileIdentifiableForRollback() throws IOException {
    Path root = temp.newFolder("disk").toPath();
    Path file = root.resolve("app/0/data");
    LocalShuffleFileOperations.FileIdentity owner =
        LocalShuffleFileOperations.createDataFile(root, file);
    try (FileChannel channel = LocalShuffleFileOperations.openFile(root, file, owner)) {
      channel.write(ByteBuffer.wrap(new byte[] {1, 2, 3}));
      Files.setLastModifiedTime(
          file, FileTime.fromMillis(Files.getLastModifiedTime(file).toMillis() + 10000L));
      Thread.currentThread().interrupt();
      assertThrows(ClosedByInterruptException.class, () -> channel.write(ByteBuffer.allocate(1)));
      LocalShuffleFileOperations.recordInterruptedWrite(root, file, owner, () -> true);
    } finally {
      Thread.interrupted();
    }
    LocalShuffleFileOperations.deleteFile(root, file, owner);
    assertFalse(Files.exists(file));
  }

  @Test
  public void aDifferentEmptyFileCannotTakeOverTheReservation() throws IOException {
    Path root = temp.newFolder("disk").toPath();
    Path file = root.resolve("app/0/data");
    LocalShuffleFileOperations.FileIdentity owner =
        LocalShuffleFileOperations.createDataFile(root, file);
    Path original = Files.move(file, file.resolveSibling("original"));
    Files.createFile(file);
    Files.setLastModifiedTime(file, Files.getLastModifiedTime(original));

    assertThrows(IOException.class, () -> LocalShuffleFileOperations.openFile(root, file, owner));
    LocalShuffleFileOperations.deleteFile(root, file, owner);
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
                  LocalShuffleFileOperations.createDataFile(root, file);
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
    LocalShuffleFileOperations.createDataFile(root, data);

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
      Files.setPosixFilePermissions(root, PosixFilePermissions.fromString("r-x------"));
      Files.setPosixFilePermissions(app, PosixFilePermissions.fromString("-wx------"));
      assumeFalse("current user can still read the directory", Files.isReadable(app));
      LocalShuffleFileOperations.FileIdentity owner =
          LocalShuffleFileOperations.createDataFile(root, data);
      Files.setPosixFilePermissions(shuffle, PosixFilePermissions.fromString("-wx------"));
      LocalShuffleFileOperations.FileIdentity indexOwner =
          LocalShuffleFileOperations.createIndexFile(root, index);
      try (FileChannel channel = LocalShuffleFileOperations.openFile(root, data, owner);
          FileChannel indexChannel = LocalShuffleFileOperations.openFile(root, index, indexOwner)) {
        channel.write(ByteBuffer.wrap(new byte[] {5}));
        indexChannel.write(ByteBuffer.wrap(new byte[] {6}));
        // A provisioned directory may stop allowing new files once both names are reserved.
        Files.setPosixFilePermissions(shuffle, PosixFilePermissions.fromString("--x------"));
        Files.setLastModifiedTime(
            data, FileTime.fromMillis(Files.getLastModifiedTime(data).toMillis() + 10000L));
        LocalShuffleFileOperations.closeFile(root, data, owner, channel);
        LocalShuffleFileOperations.closeFile(root, index, indexOwner, indexChannel);
      }
      LocalShuffleFileOperations.verifyFile(root, data, owner);
      LocalShuffleFileOperations.verifyFile(root, index, indexOwner);
      Files.setPosixFilePermissions(shuffle, PosixFilePermissions.fromString("-wx------"));
      LocalShuffleFileOperations.deleteFile(root, data, owner);
      assertFalse(Files.exists(data));
      assertArrayEquals(new byte[] {6}, Files.readAllBytes(index));
    } finally {
      Files.setPosixFilePermissions(root, PosixFilePermissions.fromString("rwx------"));
      Files.setPosixFilePermissions(app, PosixFilePermissions.fromString("rwx------"));
      if (Files.exists(shuffle)) {
        Files.setPosixFilePermissions(shuffle, PosixFilePermissions.fromString("rwx------"));
      }
    }
  }

  @Test
  public void brokenWorkingRootIsReportedAsADiskError() throws IOException {
    Path parent = temp.getRoot().toPath();
    Path root = Files.createSymbolicLink(parent.resolve("working"), parent.resolve("missing"));
    IOException failure =
        assertThrows(
            IOException.class,
            () -> LocalShuffleFileOperations.createDataFile(root, root.resolve("app/0/data")));
    assertFalse(failure instanceof FileAlreadyExistsException);
    assertTrue(Files.isSymbolicLink(root));
  }

  @Test
  public void configuredRootAliasIsAllowedAndChildAliasesAreRejected() throws IOException {
    Path real = temp.newFolder("disk").toPath();
    Path root = Files.createSymbolicLink(temp.getRoot().toPath().resolve("working"), real);
    Path data = root.resolve("app/0/data");
    LocalShuffleFileOperations.FileIdentity owner =
        LocalShuffleFileOperations.createDataFile(root, data);
    Path alias = Files.createSymbolicLink(root.resolve("alias"), root.resolve("app"));
    Path indirect = alias.resolve("0/data");
    try (FileChannel channel = LocalShuffleFileOperations.openFile(root, data, owner)) {
      IOException invalid =
          assertThrows(
              LocalShuffleFileOperations.InvalidStoragePathException.class,
              () -> LocalShuffleFileOperations.closeFile(root, indirect, owner, channel));
      assertEquals(0, invalid.getSuppressed().length);
      assertFalse(channel.isOpen());
    }
    assertThrows(
        IOException.class, () -> LocalShuffleFileOperations.openFile(root, indirect, owner));
    assertThrows(
        IOException.class,
        () -> LocalShuffleFileOperations.createDataFile(root, alias.resolve("1/data")));
    assertThrows(
        IOException.class, () -> LocalShuffleFileOperations.deleteFile(root, indirect, owner));
    Path fileAlias = Files.createSymbolicLink(data.resolveSibling("alias"), data);
    assertThrows(
        IOException.class, () -> LocalShuffleFileOperations.openFile(root, fileAlias, owner));
    assertThrows(
        IOException.class, () -> LocalShuffleFileOperations.createIndexFile(root, fileAlias));
    LocalShuffleFileOperations.deleteFile(root, fileAlias, owner);
    assertTrue(Files.isSymbolicLink(fileAlias));
    assertTrue(Files.isRegularFile(data));
  }
}
