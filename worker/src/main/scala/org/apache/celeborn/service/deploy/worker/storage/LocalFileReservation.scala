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
import java.nio.channels.FileChannel
import java.nio.file.Paths
import java.text.Normalizer
import java.util.Locale
import java.util.concurrent.locks.{Lock, ReadWriteLock}

import com.google.common.util.concurrent.Striped

import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DiskFileInfo, FileMeta}
import org.apache.celeborn.common.protocol.StorageInfo

/** Only live local writers need file identities. Recovered metadata never authorizes rollback. */
final private[worker] class LocalFileReservation(
    user: UserIdentifier,
    split: Boolean,
    meta: FileMeta,
    path: String,
    storage: StorageInfo.Type,
    workingDir: File,
    appId: String)
  extends DiskFileInfo(user, split, meta, path, storage) {

  private val lock = LocalFileReservation.lockFor(appId)
  private val data = LocalFileReservation.withLock(lock.readLock()) {
    SecureLocalFileOperations.createDataFile(workingDir.toPath, getFile.toPath)
  }
  private var index: SecureLocalFileOperations.FileIdentity = _

  def openDataFile(): FileChannel = LocalFileReservation.withLock(lock.readLock()) {
    SecureLocalFileOperations.openFile(workingDir.toPath, getFile.toPath, data)
  }

  def createIndexFile(): FileChannel = LocalFileReservation.withLock(lock.readLock()) {
    val file = Paths.get(getIndexPath)
    index = SecureLocalFileOperations.createIndexFile(workingDir.toPath, file)
    SecureLocalFileOperations.openFile(workingDir.toPath, file, index)
  }

  def withCleanup[T](f: => T): T = LocalFileReservation.withLock(lock.writeLock())(f)

  // Keep the data name reserved until the index acquired by this writer is gone.
  def deleteOwnedFiles(): Unit = {
    if (index != null) {
      SecureLocalFileOperations.deleteFile(workingDir.toPath, Paths.get(getIndexPath), index)
      index = null
    }
    SecureLocalFileOperations.deleteFile(workingDir.toPath, getFile.toPath, data)
  }
}

private[worker] object LocalFileReservation {
  // Writers can reserve and open files concurrently. Cleanup must not replace a path between
  // its identity check and open. Group case and Unicode variants on case-insensitive volumes.
  private val locks = Striped.readWriteLock(1024)

  def requireReservation(info: DiskFileInfo): LocalFileReservation = info match {
    case local: LocalFileReservation => local
    case _ => throw new IOException(s"Missing local reservation for ${info.getFilePath}")
  }

  def lockFor(appId: String): ReadWriteLock =
    locks.get(Normalizer.normalize(appId, Normalizer.Form.NFD).toLowerCase(Locale.ROOT))

  def withLock[T](lock: Lock)(f: => T): T = {
    lock.lock()
    try f
    finally lock.unlock()
  }
}
