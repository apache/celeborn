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

import java.io.{ByteArrayOutputStream, File}
import java.nio.charset.{Charset, StandardCharsets}
import java.nio.file.{Files, Path}
import java.util

import scala.collection.JavaConverters._
import scala.util.Random

import org.mockito.MockitoSugar._

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.meta.{DeviceInfo, DiskInfo}
import org.apache.celeborn.common.protocol.StorageInfo
import org.apache.celeborn.common.util.{JavaUtils, Utils}

/** One mountinfo line; mountPoint, root and source are written kernel-escaped. */
private[storage] case class MountLine(
    mountId: Int,
    parentId: Int,
    majorMinor: String,
    mountPoint: String,
    source: String,
    fsType: String = "xfs",
    root: String = "/",
    optional: Seq[String] = Seq("shared:1"),
    mountOptions: String = "rw,relatime",
    superOptions: String = "rw") {

  def bytes(charset: Charset): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    def ascii(s: String): Unit = out.write(s.getBytes(StandardCharsets.US_ASCII))
    ascii(s"$mountId $parentId $majorMinor ")
    out.write(FakeHost.kernelEscape(root.getBytes(charset)))
    ascii(" ")
    out.write(FakeHost.kernelEscape(mountPoint.getBytes(charset)))
    ascii(s" $mountOptions")
    optional.foreach(o => {
      ascii(" ")
      ascii(o)
    })
    ascii(s" - $fsType ")
    out.write(FakeHost.kernelEscape(source.getBytes(charset), escapeHash = true))
    ascii(s" $superOptions")
    out.toByteArray
  }
}

private[storage] object FakeHost {
  val VALID_STAT = "1 0 0 0 1 0 0 0 0 0 0"

  // The kernel escapes space, tab, line feed and backslash as \ooo octal
  // (seq_file mangle), and also '#' in the mount source field.
  def kernelEscape(bytes: Array[Byte], escapeHash: Boolean = false): Array[Byte] = {
    val out = new ByteArrayOutputStream(bytes.length)
    bytes.foreach { b =>
      if (b == ' '.toByte || b == '\t'.toByte || b == '\n'.toByte || b == '\\'.toByte ||
        (escapeHash && b == '#'.toByte)) {
        out.write('\\'.toInt)
        out.write('0'.toInt + ((b >> 6) & 3))
        out.write('0'.toInt + ((b >> 3) & 7))
        out.write('0'.toInt + (b & 7))
      } else {
        out.write(b)
      }
    }
    out.toByteArray
  }
}

/**
 * A fake Linux host for device discovery tests, mirroring real sysfs: block
 * devices live under `devices/` holding `dev`, `stat`, `inflight` (and
 * `partition` for partitions), and `sys/block/<name>` entries are symlinks to
 * them. mountinfo is written as raw bytes through the kernel escaper, so no
 * test ever reads the host's /proc or /sys.
 */
private[storage] class FakeHost {

  val root: Path = Files.createTempDirectory("celeborn-fake-host").toRealPath()
  val sysBlockDir: Path = Files.createDirectories(root.resolve("sys").resolve("block"))
  val devicesDir: Path = Files.createDirectories(root.resolve("devices"))
  val mountInfoPath: Path = root.resolve("mountinfo")

  def conf: CelebornConf = {
    val conf = new CelebornConf()
    conf.set(CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key, sysBlockDir.toString)
    conf
  }

  def addDevice(
      name: String,
      majorMinor: String,
      stat: Option[String] = Some(FakeHost.VALID_STAT),
      inflight: Option[String] = Some("0 0"),
      partitions: Seq[(String, String)] = Seq.empty,
      dangling: Boolean = false,
      devContent: Option[String] = None): this.type = {
    val deviceDir = devicesDir.resolve(name)
    if (dangling) {
      // a block entry whose devices/ target is absent, as seen in containers
      Files.createSymbolicLink(sysBlockDir.resolve(name), deviceDir)
      return this
    }
    Files.createDirectories(deviceDir)
    write(deviceDir.resolve("dev"), devContent.getOrElse(majorMinor))
    stat.foreach(write(deviceDir.resolve("stat"), _))
    inflight.foreach(write(deviceDir.resolve("inflight"), _))
    partitions.foreach { case (sub, subMajorMinor) =>
      val subDir = Files.createDirectories(deviceDir.resolve(sub))
      write(subDir.resolve("dev"), subMajorMinor)
      write(subDir.resolve("partition"), "1")
    }
    Files.createSymbolicLink(sysBlockDir.resolve(name), deviceDir)
    this
  }

  /**
   * holder/slaves/<targetName> -> devices/<targetPath> and
   * devices/<targetPath>/holders/<holder> -> holder, as for LVM on a partition.
   * `targetPath` is relative to devices/ (e.g. "sda/sda1").
   */
  def addSlaveLink(holder: String, targetPath: String): this.type = {
    val target = devicesDir.resolve(targetPath)
    val slaves = Files.createDirectories(devicesDir.resolve(holder).resolve("slaves"))
    Files.createSymbolicLink(slaves.resolve(target.getFileName.toString), target)
    val holders = Files.createDirectories(target.resolve("holders"))
    Files.createSymbolicLink(holders.resolve(holder), devicesDir.resolve(holder))
    this
  }

  def writeMountInfo(
      lines: Seq[MountLine],
      charset: Charset = StandardCharsets.UTF_8): this.type = {
    val out = new ByteArrayOutputStream()
    lines.foreach { line =>
      out.write(line.bytes(charset))
      out.write('\n'.toInt)
    }
    Files.write(mountInfoPath, out.toByteArray)
    this
  }

  /**
   * @param df output for `df -aP`; when absent the command must never run,
   *           so a stub failure makes a df fallback visible as a test failure
   */
  def discover(
      dirs: Seq[File],
      charset: Charset = StandardCharsets.UTF_8,
      df: Option[String] = None): (util.Map[String, DeviceInfo], util.Map[String, DiskInfo]) = {
    var result: (util.Map[String, DeviceInfo], util.Map[String, DiskInfo]) = null
    // built outside the mock: Utils is stubbed inside and conf reads Utils
    val conf = this.conf
    withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
      df match {
        case Some(output) =>
          when(Utils.runCommand("df -aP")).thenReturn(output)
        case None =>
          when(Utils.runCommand("df -aP")).thenThrow(
            new AssertionError("df must not run when mountinfo resolves every dir"))
      }
      result = DeviceInfo.getDeviceAndDiskInfos(
        dirs.map(f => (f, Long.MaxValue, 1, StorageInfo.Type.HDD)),
        conf,
        mountInfoPath = mountInfoPath,
        pathCharset = charset)
    }
    result
  }

  /** Runs discovery on `lines`, their reverse and seeded shuffles; results must be identical. */
  def discoverAllOrders(
      lines: Seq[MountLine],
      dirs: Seq[File],
      charset: Charset = StandardCharsets.UTF_8)
      : (util.Map[String, DeviceInfo], util.Map[String, DiskInfo]) = {
    def snapshot(result: (util.Map[String, DeviceInfo], util.Map[String, DiskInfo]))
        : Seq[(String, Boolean, String, List[String])] = {
      result._2.values().asScala.toSeq.map(diskInfo =>
        (
          diskInfo.deviceInfo.name,
          diskInfo.deviceInfo.deviceStatAvailable,
          diskInfo.mountPoint,
          diskInfo.dirs.map(_.toString).sorted)).sortBy(_._3)
    }
    val orders = Seq(lines, lines.reverse) ++
      Seq(11, 22, 33).map(seed => new Random(seed).shuffle(lines))
    val results = orders.map { order =>
      writeMountInfo(order, charset)
      discover(dirs, charset)
    }
    results.tail.foreach { result =>
      assert(
        snapshot(result) == snapshot(results.head),
        "discovery result depends on mountinfo line order")
    }
    results.head
  }

  def delete(): Unit = {
    JavaUtils.deleteRecursively(root.toFile)
  }

  private def write(path: Path, content: String): Unit = {
    Files.write(path, content.getBytes(StandardCharsets.US_ASCII))
  }
}
