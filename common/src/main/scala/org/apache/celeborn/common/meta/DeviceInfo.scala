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

package org.apache.celeborn.common.meta

import java.io.{ByteArrayOutputStream, File, IOException}
import java.nio.charset.{Charset, StandardCharsets}
import java.nio.file.{Files, LinkOption, Path, Paths}
import java.util

import scala.annotation.tailrec
import scala.collection.JavaConverters._
import scala.collection.mutable.ListBuffer

import org.slf4j.LoggerFactory

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.protocol.StorageInfo
import org.apache.celeborn.common.util.{JavaUtils, Utils}
import org.apache.celeborn.common.util.Utils.runCommand

class DiskInfo(
    val mountPoint: String,
    var actualUsableSpace: Long,
    var avgFlushTime: Long, // in nano seconds
    var avgFetchTime: Long, // in nano seconds
    var activeSlots: Long,
    val dirs: List[File],
    val deviceInfo: DeviceInfo) extends Serializable with Logging {

  def this(
      mountPoint: String,
      usableSpace: Long,
      avgFlushTime: Long,
      avgFetchTime: Long,
      activeSlots: Long) = {
    this(mountPoint, usableSpace, avgFlushTime, avgFetchTime, activeSlots, List.empty, null)
  }

  def this(
      mountPoint: String,
      usableSpace: Long,
      avgFlushTime: Long,
      avgFetchTime: Long,
      activeSlots: Long,
      storageType: StorageInfo.Type) = {
    this(mountPoint, usableSpace, avgFlushTime, avgFetchTime, activeSlots, List.empty, null)
    this.storageType = storageType
  }

  def this(
      mountPoint: String,
      dirs: List[File],
      deviceInfo: DeviceInfo,
      conf: CelebornConf) = {
    this(mountPoint, 0, 0, 0, 0, dirs, deviceInfo)
    flushTimeMetrics =
      new TimeWindow(
        conf.workerDiskTimeSlidingWindowSize,
        conf.workerDiskTimeSlidingWindowMinFlushCount)
    fetchTimeMetrics =
      new TimeWindow(
        conf.workerDiskTimeSlidingWindowSize,
        conf.workerDiskTimeSlidingWindowMinFetchCount)
  }

  var flushTimeMetrics: TimeWindow = _
  var fetchTimeMetrics: TimeWindow = _
  var status: DiskStatus = DiskStatus.HEALTHY
  var threadCount = 1
  var configuredUsableSpace = 0L
  var totalSpace = 0L
  var storageType: StorageInfo.Type = StorageInfo.Type.SSD
  var maxSlots: Long = 0
  var availableSlots: Long = 0
  lazy val shuffleAllocations = new util.HashMap[String, Integer]()
  lazy val applicationAllocations = new util.HashMap[String, Integer]()

  def isHealthy: Boolean = {
    DiskStatus.HEALTHY.equals(status) && actualUsableSpace > 0
  }

  def setStorageType(storageType: StorageInfo.Type) = {
    this.storageType = storageType
  }

  def setStatus(status: DiskStatus): this.type = this.synchronized {
    this.status = status
    this
  }

  def setUsableSpace(usableSpace: Long): this.type = this.synchronized {
    this.actualUsableSpace = usableSpace
    this
  }

  def setTotalSpace(totalSpace: Long): this.type = this.synchronized {
    this.totalSpace = totalSpace
    this
  }

  def updateFlushTime(): Unit = {
    avgFlushTime = flushTimeMetrics.getAverage()
  }

  def updateFetchTime(): Unit = {
    avgFetchTime = fetchTimeMetrics.getAverage()
  }

  /**
   * Returns the available slots of the disk calculated by maxSlots minus activeSlots.
   * Returns zero for the negative slots calculated.
   *
   * <b>Note:</b>`maxSlots` is calculated by actualUsableSpace divided estimatedPartitionSize.
   * Meanwhile, `activeSlots` include slots reserved.
   *
   * @return the available slots of the disk.
   */
  def getAvailableSlots(): Long = {
    math.max(availableSlots, 0L)
  }

  def allocateSlots(shuffleKey: String, slots: Int): Unit = this.synchronized {
    val applicationId = Utils.splitShuffleKey(shuffleKey)._1
    val shuffleAllocated = shuffleAllocations.getOrDefault(shuffleKey, 0)
    val applicationAllocated = applicationAllocations.getOrDefault(applicationId, 0)
    shuffleAllocations.put(shuffleKey, shuffleAllocated + slots)
    applicationAllocations.put(applicationId, applicationAllocated + slots)
    activeSlots = activeSlots + slots
  }

  def releaseSlots(shuffleKey: String, slots: Int): Unit = this.synchronized {
    val applicationId = Utils.splitShuffleKey(shuffleKey)._1
    val shuffleAllocated = shuffleAllocations.getOrDefault(shuffleKey, 0)
    val applicationAllocated = applicationAllocations.getOrDefault(applicationId, 0)
    if (shuffleAllocated < slots) {
      logError(s"allocated $shuffleAllocated is less than to release $slots !")
    } else {
      shuffleAllocations.put(shuffleKey, shuffleAllocated - slots)
      applicationAllocations.put(applicationId, applicationAllocated - slots)
    }
    activeSlots -= Math.min(shuffleAllocated, slots)
  }

  def releaseSlots(shuffleKey: String): Unit = this.synchronized {
    val allocated = shuffleAllocations.remove(shuffleKey)
    if (allocated != null) {
      val applicationId = Utils.splitShuffleKey(shuffleKey)._1
      var applicationAllocated = applicationAllocations.getOrDefault(applicationId, 0)
      applicationAllocated = applicationAllocated - allocated
      if (applicationAllocated <= 0) {
        applicationAllocations.remove(applicationId)
      } else {
        applicationAllocations.put(applicationId, applicationAllocated)
      }
      activeSlots = activeSlots - allocated
    }
  }

  def getShuffleKeySet(): util.HashSet[String] = this.synchronized {
    new util.HashSet(shuffleAllocations.keySet())
  }

  def getApplicationIdSet(): util.HashSet[String] = this.synchronized {
    new util.HashSet(applicationAllocations.keySet())
  }

  override def toString: String = this.synchronized {
    val (emptyShuffles, nonEmptyShuffles) = shuffleAllocations.asScala.partition(_._2 == 0)
    s"DiskInfo(maxSlots: $maxSlots," +
      s" availableSlots: $availableSlots," +
      s" committed shuffles ${emptyShuffles.size}," +
      s" running applications ${applicationAllocations.size}," +
      s" mountPoint: $mountPoint," +
      s" usableSpace: ${Utils.bytesToString(actualUsableSpace)}," +
      s" totalSpace: ${Utils.bytesToString(totalSpace)}," +
      s" avgFlushTime: ${Utils.nanoDurationToString(avgFlushTime)}," +
      s" avgFetchTime: ${Utils.nanoDurationToString(avgFetchTime)}," +
      s" activeSlots: $activeSlots," +
      s" storageType: $storageType)" +
      s" status: $status" +
      s" dirs ${dirs.mkString("\t")}" +
      s" shuffleAllocations: ${nonEmptyShuffles.toMap}"

  }
}

class DeviceInfo(val name: String) extends Serializable {
  var diskInfos: ListBuffer[DiskInfo] = new ListBuffer[DiskInfo]()
  // if deviceStatAvailable is false means that there is no device info found.
  var deviceStatAvailable = true

  def addDiskInfo(diskInfo: DiskInfo): Unit = {
    diskInfos.append(diskInfo)
  }

  override def hashCode(): Int = {
    name.hashCode
  }

  override def equals(obj: Any): Boolean = {
    obj.isInstanceOf[DeviceInfo] && name.equals(obj.asInstanceOf[DeviceInfo].name)
  }

  override def toString: String = {
    s"DeviceName: ${name}\tMount Infos: ${diskInfos.mkString("\n")}"
  }
}

object DeviceInfo {
  val logger = LoggerFactory.getLogger(classOf[DeviceInfo])

  private val MOUNT_INFO_PATH = "/proc/self/mountinfo"

  // mountinfo stores the raw path bytes; decode them with the charset the JVM
  // uses for file paths so mount points compare equal to File.getCanonicalPath.
  private val fileSystemCharset: Charset =
    try {
      Option(System.getProperty("sun.jnu.encoding"))
        .map(Charset.forName)
        .getOrElse(Charset.defaultCharset())
    } catch {
      case _: IllegalArgumentException => Charset.defaultCharset()
    }

  /**
   * @param workingDirs array of (workingDir, max usable space, flush thread count, storage type)
   * @return it will return two maps
   *         (deviceName -> deviceInfo)
   *         (mount point -> diskInfo)
   */
  def getDeviceAndDiskInfos(
      workingDirs: Seq[(File, Long, Int, StorageInfo.Type)],
      conf: CelebornConf): (util.Map[String, DeviceInfo], util.Map[String, DiskInfo]) = {
    getDeviceAndDiskInfos(
      workingDirs,
      conf,
      mountInfoPath = Paths.get(MOUNT_INFO_PATH),
      pathCharset = fileSystemCharset)
  }

  private[celeborn] def getDeviceAndDiskInfos(
      workingDirs: Seq[(File, Long, Int, StorageInfo.Type)],
      conf: CelebornConf,
      mountInfoPath: Path,
      pathCharset: Charset): (util.Map[String, DeviceInfo], util.Map[String, DiskInfo]) = {
    val deviceNameToDeviceInfo = new util.HashMap[String, DeviceInfo]()
    val mountPointToDeviceInfo = new util.HashMap[String, DeviceInfo]()

    // mount point -> file system, e.g. (/mnt/disk1 -> /dev/vdb). Only needed for
    // working dirs that cannot be resolved through mountinfo.
    lazy val dfMounts: Map[String, String] = {
      val dfResult = runCommand("df -ah").trim
      logger.info(s"df result\n$dfResult")
      dfResult
        .split("[\n\r]")
        .tail
        .map { line =>
          val tokens = line.trim.split("[ \t]+")
          (tokens.last, tokens.head)
        }
        // Keep the first entry of a mount point listed more than once, as before;
        // this map is only a fallback for working dirs not resolved through mountinfo.
        .reverse
        .toMap
    }

    // (vda, vdb)
    val sysBlockDir = conf.workerDiskMonitorSysBlockDir
    val blocks =
      Option(new File(sysBlockDir).list()).getOrElse(Array.empty[String]).sorted
    logger.info(s"ls block\n${blocks.mkString(" ")}")
    if (blocks.isEmpty) {
      logger.warn(
        s"No block devices listed in $sysBlockDir " +
          s"(${CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key}); " +
          "device monitoring is unavailable for all disks.")
    }

    // Canonicalize every working dir before reading mountinfo: canonicalizing a
    // path can trigger an automount that mountinfo must already reflect.
    val canonicalPaths = workingDirs.map { case (dir, _, _, _) => dir.getCanonicalPath }

    val mountInfos = readMountInfos(mountInfoPath, pathCharset)

    // major:minor -> listed block device name, from the dev files under sysBlockDir
    val majorMinorToName = blockDeviceMajorMinors(sysBlockDir, blocks)

    // One counter check per block device, so each device warns at most once
    val counterChecks = new util.HashMap[String, java.lang.Boolean]()
    def countersAvailable(deviceName: String): Boolean = {
      counterChecks.computeIfAbsent(
        deviceName,
        new util.function.Function[String, java.lang.Boolean]() {
          override def apply(name: String): java.lang.Boolean =
            deviceCountersAvailable(sysBlockDir, name)
        }).booleanValue()
    }

    // working dir -> (mount point, device name, matched a listed block device)
    def resolveMount(path: String): Option[(String, String, Boolean)] = {
      getVisibleMount(path, mountInfos) match {
        case Some(mount) =>
          // The mount source is whichever alias the filesystem was mounted from,
          // e.g. /dev/mapper/vg0-lv0 or /dev/vg0/lv0 for LVM, which need not match
          // the kernel name (dm-0) listed in /sys/block. The mount's major:minor
          // identifies the block device regardless of the alias used.
          majorMinorToName.get(mount.majorMinor) match {
            case Some(deviceName) =>
              logger.info(
                s"Working dir $path: mount point ${mount.mountPoint}, " +
                  s"${mount.majorMinor} -> $deviceName via dev file under $sysBlockDir")
              Some((mount.mountPoint, deviceName, true))
            case None =>
              logger.info(
                s"Working dir $path: mount point ${mount.mountPoint}, no block " +
                  s"device for ${mount.majorMinor}, using mount source ${mount.source}")
              Some((mount.mountPoint, unresolvedDeviceName(mount), false))
          }
        case None =>
          val mountPoint = getMountPoint(path, dfMounts.keySet.asJava)
          if (mountPoint.isEmpty) {
            None
          } else {
            logger.info(
              s"Working dir $path: not in mountinfo, using df mount point " +
                s"$mountPoint on ${dfMounts(mountPoint)}")
            val sourceName = lastPathSegment(dfMounts(mountPoint))
            // legacy longest-prefix match of the df source name against the
            // listed block devices
            val matched =
              blocks.filter(sourceName.startsWith).sortBy(-_.length).headOption
            Some((mountPoint, matched.getOrElse(sourceName), matched.isDefined))
          }
      }
    }

    val workingDirToMount = workingDirs.zip(canonicalPaths).map {
      case (workingDir, path) => (workingDir, path) -> resolveMount(path)
    }

    workingDirToMount.flatMap(_._2).distinct.foreach {
      case (mountPoint, deviceName, matchedBlock) =>
        val newDeviceInfoFunc =
          new util.function.Function[String, DeviceInfo]() {
            override def apply(s: String): DeviceInfo = {
              val deviceInfo = new DeviceInfo(s)
              // A device resolved to a block device can only be checked for IO
              // hang when its stat and inflight counters are readable.
              deviceInfo.deviceStatAvailable = matchedBlock && countersAvailable(s)
              deviceInfo
            }
          }

        val deviceInfo =
          deviceNameToDeviceInfo.computeIfAbsent(deviceName, newDeviceInfoFunc)
        mountPointToDeviceInfo.putIfAbsent(mountPoint, deviceInfo)
    }

    val retDeviceInfos = JavaUtils.newConcurrentHashMap[String, DeviceInfo]()
    val retDiskInfos = JavaUtils.newConcurrentHashMap[String, DiskInfo]()

    workingDirToMount.groupBy { case (_, mount) => mount.map(_._1).getOrElse("") }.foreach {
      case (mountPoint, dirMounts) =>
        val dirs = dirMounts.map(_._1)
        if (mountPoint.nonEmpty) {
          val deviceInfo = mountPointToDeviceInfo.get(mountPoint)
          val diskInfo = new DiskInfo(
            mountPoint,
            dirs.map { case (_, path) => new File(path) }.toList,
            deviceInfo,
            conf)
          val (_, maxUsableSpace, threadCount, storageType) = dirs(0)._1
          diskInfo.configuredUsableSpace = maxUsableSpace
          diskInfo.totalSpace = maxUsableSpace
          diskInfo.threadCount = threadCount
          diskInfo.storageType = storageType
          deviceInfo.addDiskInfo(diskInfo)
          retDiskInfos.put(mountPoint, diskInfo)
        } else {
          logger.warn(
            s"Can't find mount point for ${dirs.map(_._2).mkString(",")}")
        }
    }
    deviceNameToDeviceInfo.asScala.foreach {
      case (_, deviceInfo) =>
        if (deviceInfo.diskInfos.nonEmpty) {
          retDeviceInfos.put(deviceInfo.name, deviceInfo)
        }
    }

    logger.info(s"Device initialization \n " +
      s"$retDeviceInfos \n $retDiskInfos")

    (retDeviceInfos, retDiskInfos)
  }

  /** A line of /proc/self/mountinfo, with mountPoint and source unescaped. */
  private[meta] case class MountInfo(
      mountId: Int,
      parentId: Int,
      majorMinor: String,
      mountPoint: String,
      source: String)

  private[meta] def readMountInfos(mountInfoPath: Path, charset: Charset): Seq[MountInfo] = {
    try {
      splitBytes(Files.readAllBytes(mountInfoPath), 0x0A.toByte)
        .flatMap(line => parseMountInfo(line, charset))
        .toSeq
    } catch {
      case e: IOException =>
        logger.warn(s"Failed to read $mountInfoPath, falling back to mounts reported by df.", e)
        Seq.empty
    }
  }

  private def splitBytes(bytes: Array[Byte], delimiter: Byte): Seq[Array[Byte]] = {
    val parts = new ListBuffer[Array[Byte]]()
    var start = 0
    bytes.indices.foreach { i =>
      if (bytes(i) == delimiter) {
        parts += util.Arrays.copyOfRange(bytes, start, i)
        start = i + 1
      }
    }
    parts += util.Arrays.copyOfRange(bytes, start, bytes.length)
    parts.toSeq
  }

  /**
   * Parses one mountinfo line on its raw bytes; mount point and source are
   * unescaped and decoded with `charset`, the JVM path charset. Octal escapes
   * must be restored before decoding: e.g. with Shift_JIS the byte 0x5C is
   * written as \134 and is also the trailing byte of multibyte characters, so
   * decoding first would corrupt the path.
   */
  private[meta] def parseMountInfo(
      line: Array[Byte],
      charset: Charset): Option[MountInfo] = {
    // 36 35 253:0 / /mnt/disk1 rw,noatime shared:1 - xfs /dev/mapper/vg0-lv0 rw
    // Fields are separated by single spaces; spaces inside a field are escaped as \040.
    val tokens = splitBytes(line, 0x20.toByte)
    // Optional fields such as shared:1 start at index 6 and end with "-".
    val separator =
      tokens.indexWhere(t => t.length == 1 && t(0) == '-'.toByte, 6)
    if (separator < 0 || separator + 2 >= tokens.length ||
      !isAsciiNumber(tokens(0)) || !isAsciiNumber(tokens(1)) ||
      !isAsciiMajorMinor(tokens(2))) {
      None
    } else {
      Some(MountInfo(
        asciiToInt(tokens(0)),
        asciiToInt(tokens(1)),
        new String(tokens(2), StandardCharsets.US_ASCII),
        decodeMountInfoField(tokens(4), charset),
        decodeMountInfoField(tokens(separator + 2), charset)))
    }
  }

  private def isAsciiNumber(field: Array[Byte]): Boolean = {
    field.nonEmpty && field.forall(b => b >= '0'.toByte && b <= '9'.toByte)
  }

  private def isAsciiMajorMinor(field: Array[Byte]): Boolean = {
    val parts = splitBytes(field, ':'.toByte)
    parts.length == 2 && parts.forall(isAsciiNumber)
  }

  private def asciiToInt(field: Array[Byte]): Int = {
    field.foldLeft(0)((n, b) => n * 10 + (b - '0'.toByte))
  }

  /** Restores the kernel's \ooo octal escapes, then decodes with `charset`. */
  private def decodeMountInfoField(field: Array[Byte], charset: Charset): String = {
    val out = new ByteArrayOutputStream(field.length)
    var i = 0
    while (i < field.length) {
      if (field(i) == '\\'.toByte && i + 3 < field.length &&
        field(i + 1) >= '0'.toByte && field(i + 1) <= '3'.toByte &&
        field(i + 2) >= '0'.toByte && field(i + 2) <= '7'.toByte &&
        field(i + 3) >= '0'.toByte && field(i + 3) <= '7'.toByte) {
        out.write(
          ((field(i + 1) - '0') << 6) | ((field(i + 2) - '0') << 3) | (field(i + 3) - '0'))
        i += 4
      } else {
        out.write(field(i))
        i += 1
      }
    }
    new String(out.toByteArray, charset)
  }

  /**
   * Walks the mount tree the way path lookup does, starting from the mounts whose
   * parent is not listed: at each mount, the child covering `path` with the shortest
   * mount point is the next one crossed. This picks the mount visible at `path`
   * regardless of the order of mountinfo lines, including mounts stacked on or
   * attached beneath the same mount point and mounts hidden by a mount on an
   * ancestor directory. It relies on the kernel invariant that a mount stacked on
   * top of another is always a child of the mount it covers.
   *
   * @return the mount visible at `path`, or None if no mount covers it
   */
  private[meta] def getVisibleMount(path: String, mountInfos: Seq[MountInfo]): Option[MountInfo] = {
    val mountIds = mountInfos.map(_.mountId).toSet
    val children = mountInfos.groupBy { mount =>
      if (mount.parentId == mount.mountId || !mountIds.contains(mount.parentId)) None
      else Some(mount.parentId)
    }

    @tailrec
    def walk(parentId: Option[Int], visible: Option[MountInfo]): Option[MountInfo] = {
      val covering =
        children.getOrElse(parentId, Seq.empty).filter(m => isOnMountPoint(path, m.mountPoint))
      if (covering.isEmpty) {
        visible
      } else {
        val minLength = covering.map(_.mountPoint.length).min
        // By that invariant, two covering children with the same mount point
        // should not exist (they can appear as separate tree roots); prefer the
        // highest mount id so the result never depends on mountinfo line order.
        val next =
          covering.filter(_.mountPoint.length == minLength).maxBy(_.mountId)
        walk(Some(next.mountId), Some(next))
      }
    }

    walk(None, None)
  }

  private def isOnMountPoint(path: String, mountPoint: String): Boolean = {
    path == mountPoint || mountPoint == "/" || path.startsWith(mountPoint + "/")
  }

  private def lastPathSegment(fileSystem: String): String = {
    fileSystem.substring(fileSystem.lastIndexOf('/') + 1)
  }

  /**
   * Maps every major:minor published under `sysBlockDir` to the name of the
   * listed block device it belongs to: `<b>/dev` for the whole device `b` and
   * `<b>/<sub>/dev` for a partition `<sub>` of `b`. A subdirectory only counts
   * as a partition when it is a real directory (not a symlink, so the slaves/
   * and holders/ entries are excluded) and contains a `partition` file.
   * `sysBlockDir/<b>` itself is followed because it is a symlink into devices/
   * in real sysfs. Block names are iterated in sorted order; when a major:minor
   * is published twice the first entry wins and a warning is logged.
   */
  private def blockDeviceMajorMinors(
      sysBlockDir: String,
      blocks: Seq[String]): Map[String, String] = {
    val majorMinorToName = new util.LinkedHashMap[String, String]()
    def addEntry(majorMinor: String, name: String): Unit = {
      Option(majorMinorToName.get(majorMinor)) match {
        case Some(existing) =>
          logger.warn(
            s"Both $existing and $name publish device $majorMinor under " +
              s"$sysBlockDir, resolving to $existing.")
        case None =>
          majorMinorToName.put(majorMinor, name)
      }
    }
    blocks.foreach { name =>
      val blockPath = Paths.get(sysBlockDir, name)
      readDevFile(blockPath.resolve("dev")).foreach(addEntry(_, name))
      Option(blockPath.toFile.list()).getOrElse(Array.empty[String]).foreach { sub =>
        val subPath = blockPath.resolve(sub)
        if (Files.isDirectory(subPath, LinkOption.NOFOLLOW_LINKS) &&
          Files.exists(subPath.resolve("partition"), LinkOption.NOFOLLOW_LINKS)) {
          readDevFile(subPath.resolve("dev")).foreach(addEntry(_, name))
        }
      }
    }
    majorMinorToName.asScala.toMap
  }

  /** @return the trimmed `<major:minor>` content of a sysfs dev file, if readable */
  private def readDevFile(path: Path): Option[String] = {
    try {
      val content =
        new String(Files.readAllBytes(path), StandardCharsets.US_ASCII).trim
      if (content.matches("\\d+:\\d+")) Some(content) else None
    } catch {
      case _: IOException => None
    }
  }

  /**
   * A name for a mount that resolved through mountinfo but whose major:minor
   * matches no listed block device (tmpfs, overlay, btrfs 0:NN, missing or
   * partial sysfs): `<last path segment of the source>@<major:minor>`, or just
   * `<major:minor>` when the source has no last segment. The '@' never appears
   * in a kernel block name, so it can never merge with a real device.
   */
  private def unresolvedDeviceName(mount: MountInfo): String = {
    val segment = lastPathSegment(mount.source)
    if (segment.isEmpty) mount.majorMinor else s"$segment@${mount.majorMinor}"
  }

  /**
   * Checks that the stat and inflight counters of a block device are readable
   * at discovery, the way ObservedDevice.ioHang parses them, and warns once if
   * IO hang detection is disabled for the device.
   */
  private def deviceCountersAvailable(
      sysBlockDir: String,
      name: String): java.lang.Boolean = {
    val problems = Seq(
      counterFileProblem(Paths.get(sysBlockDir, name, "stat"), 5),
      counterFileProblem(Paths.get(sysBlockDir, name, "inflight"), 2)).flatten
    if (problems.nonEmpty) {
      logger.warn(
        s"IO hang detection is disabled for device $name: " +
          problems.mkString("; ") +
          s". Check the files under " +
          s"${CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key} (=$sysBlockDir).")
      false
    } else {
      true
    }
  }

  /**
   * @return why `path` cannot serve as an IO counter file: its first line must
   *         hold at least `minFields` whitespace-separated numeric fields
   */
  private def counterFileProblem(path: Path, minFields: Int): Option[String] = {
    try {
      val reader = Files.newBufferedReader(path, StandardCharsets.US_ASCII)
      try {
        Option(reader.readLine()) match {
          case None =>
            Some(s"$path is empty")
          case Some(line) =>
            val fields = line.trim.split("\\s+").filter(_.nonEmpty)
            if (fields.length < minFields || !fields.forall(_.matches("\\d+"))) {
              Some(s"$path does not contain $minFields numeric fields")
            } else {
              None
            }
        }
      } finally {
        reader.close()
      }
    } catch {
      case e: IOException =>
        Some(s"$path is not readable: ${e.getMessage}")
    }
  }

  def getMountPoint(absPath: String, mountPoints: util.Set[String]): String = {
    var curMax = -1
    var curMount = ""
    mountPoints.asScala.foreach(mount => {
      if (absPath.startsWith(mount) && mount.length > curMax) {
        if (absPath.length == mount.length) {
          return mount
        } else if (absPath.length > mount.length &&
          (mount == "/" || absPath.substring(mount.length, mount.length + 1) == "/")) {
          curMax = mount.length
          curMount = mount
        }
      }
    })
    curMount
  }

  def getMountPoint(absPath: String, diskInfos: util.Map[String, DiskInfo]): String = {
    getMountPoint(absPath, diskInfos.keySet())
  }
}
