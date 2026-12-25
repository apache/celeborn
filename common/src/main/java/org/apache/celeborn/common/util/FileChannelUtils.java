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

package org.apache.celeborn.common.util;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;

public class FileChannelUtils {

  /**
   * The configured Worker root can be a mount alias. Only the Worker and trusted administrators may
   * modify its contents. Check the two directories below it at open time, including for recovered
   * files and for clients reading a local stream.
   */
  public static void checkShuffleDirectory(Path root, Path file) throws IOException {
    if (root == null) {
      // Standalone file buffers do not belong to a Worker storage directory.
      return;
    }
    root = root.toAbsolutePath();
    file = file.toAbsolutePath();
    if (!file.startsWith(root) || file.getNameCount() != root.getNameCount() + 3) {
      throw new IOException("Unexpected shuffle file relative to " + root);
    }
    Path child = file.subpath(root.getNameCount(), file.getNameCount());
    if (child.startsWith("..")
        || !child.equals(child.normalize())
        || !Files.isDirectory(file.getParent().getParent(), LinkOption.NOFOLLOW_LINKS)
        || !Files.isDirectory(file.getParent(), LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Invalid local shuffle directory for " + file);
    }
  }

  public static Path checkShuffleFile(Path root, Path file) throws IOException {
    checkShuffleDirectory(root, file);
    if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Expected a regular shuffle file at " + file);
    }
    return file;
  }

  public static FileChannel openReadableFileChannel(String filePath, Path root) throws IOException {
    return FileChannel.open(
        checkShuffleFile(root, Paths.get(filePath)),
        StandardOpenOption.READ,
        LinkOption.NOFOLLOW_LINKS);
  }

  public static FileChannel createWritableFileChannel(String filePath) throws IOException {
    return FileChannel.open(
        Paths.get(filePath), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
  }

  public static FileChannel openReadableFileChannel(String filePath) throws IOException {
    return FileChannel.open(Paths.get(filePath), StandardOpenOption.READ);
  }
}
