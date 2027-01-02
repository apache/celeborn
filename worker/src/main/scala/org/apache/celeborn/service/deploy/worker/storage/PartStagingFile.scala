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

package org.apache.celeborn.service.deploy.worker.storage

import java.io.{File, IOException}
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.{Files, StandardOpenOption}

import io.netty.buffer.CompositeByteBuf

/**
 * A local file that holds the bytes of a multipart (S3/OSS) file that are not uploaded yet,
 * because together they are below the store's minimum part size. The next part uploads them
 * first. Appends, reads and resets run on the writer's flusher thread, so they are ordered. The
 * file is opened per operation, so that a worker with many open files holds no descriptors.
 */
private[storage] class PartStagingFile(val file: File) {
  private var closed = false

  file.getParentFile.mkdirs()
  Files.deleteIfExists(file.toPath)
  Files.createFile(file.toPath)

  def append(buffer: CompositeByteBuf): Unit = synchronized {
    ensureOpen()
    val channel = FileChannel.open(
      file.toPath,
      StandardOpenOption.CREATE,
      StandardOpenOption.WRITE,
      StandardOpenOption.APPEND)
    try {
      val buffers = buffer.nioBuffers()
      val length = buffer.readableBytes()
      var written = 0L
      while (written < length) {
        written += channel.write(buffers)
      }
    } finally {
      channel.close()
    }
  }

  /** Reads the first `length` staged bytes into `dest`. */
  def readInto(dest: Array[Byte], length: Int): Unit = synchronized {
    ensureOpen()
    val channel = FileChannel.open(file.toPath, StandardOpenOption.READ)
    try {
      val target = ByteBuffer.wrap(dest, 0, length)
      var position = 0L
      while (target.hasRemaining) {
        val read = channel.read(target, position)
        if (read < 0) {
          throw new IOException(
            s"Staged part file $file has ${channel.size()} bytes, expected $length.")
        }
        position += read
      }
    } finally {
      channel.close()
    }
  }

  /** Drops the staged bytes once they are uploaded. */
  def reset(): Unit = synchronized {
    ensureOpen()
    Files.deleteIfExists(file.toPath)
  }

  /** Deletes the file. Later operations fail, so a running flush cannot re-create it. */
  def close(): Unit = synchronized {
    closed = true
    Files.deleteIfExists(file.toPath)
  }

  private def ensureOpen(): Unit = {
    if (closed) {
      throw new IOException(s"Staged part file $file is closed.")
    }
  }
}

private[storage] object PartStagingFile {
  val SUFFIX = ".staged-part"
}
