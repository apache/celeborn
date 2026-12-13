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

import java.io.{File, IOException}
import java.nio.charset.Charset
import java.nio.file.{Files, Path, Paths}
import java.util

import scala.annotation.tailrec
import scala.collection.JavaConverters._
import scala.collection.mutable.ListBuffer
import scala.util.matching.Regex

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
    val blocks = Option(new File(sysBlockDir).list()).getOrElse(Array.empty[String])
    logger.info(s"ls block\n${blocks.mkString(" ")}")
    if (blocks.isEmpty) {
      logger.warn(
        s"No block devices listed in $sysBlockDir " +
          s"(${CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key}); " +
          "device monitoring is unavailable for all disks.")
    }
    val sysDevBlockDir =
      Option(Paths.get(sysBlockDir).getParent).map(_.resolve("dev").resolve("block"))
    sysDevBlockDir match {
      case Some(dir) if !Files.isDirectory(dir) =>
        logger.warn(
          s"$dir is not a directory; block devices are resolved by mount source " +
            s"name instead of major:minor. The parent of " +
            s"${CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key} must be the sysfs root.")
      case None =>
        logger.warn(
          s"$sysBlockDir has no parent directory to resolve dev/block under; block " +
            "devices are resolved by mount source name instead of major:minor. The " +
            s"parent of ${CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key} must " +
            "be the sysfs root.")
      case _ =>
    }
    val blockSet = blocks.toSet

    val mountInfos = readMountInfos(mountInfoPath, pathCharset)

    // working dir -> (mount point, device name, resolved through sysfs)
    def resolveMount(workingDir: File): Option[(String, String, Boolean)] = {
      val path = workingDir.getCanonicalPath
      getVisibleMount(path, mountInfos) match {
        case Some(mount) =>
          // The mount source is whichever alias the filesystem was mounted from,
          // e.g. /dev/mapper/vg0-lv0 or /dev/vg0/lv0 for LVM, which need not match
          // the kernel name (dm-0) listed in /sys/block. The mount's major:minor
          // identifies the block device regardless of the alias used.
          getKernelNames(sysDevBlockDir, mount.majorMinor) match {
            case Some(deviceNames) =>
              // A sysfs-resolved name must match a listed block device exactly;
              // when none does, the link target name is used but the device is
              // reported as not found rather than attributed to another disk.
              val deviceName =
                deviceNames.find(blockSet.contains).getOrElse(deviceNames.head)
              logger.info(
                s"Working dir $path: mount point ${mount.mountPoint}, " +
                  s"${mount.majorMinor} -> $deviceName via ${sysDevBlockDir.get}")
              Some((mount.mountPoint, deviceName, true))
            case None =>
              logger.info(
                s"Working dir $path: mount point ${mount.mountPoint}, no block " +
                  s"device for ${mount.majorMinor}, using mount source ${mount.source}")
              Some((mount.mountPoint, lastPathSegment(mount.source), false))
          }
        case None =>
          val mountPoint = getMountPoint(path, dfMounts.keySet.asJava)
          if (mountPoint.isEmpty) {
            None
          } else {
            logger.info(
              s"Working dir $path: not in mountinfo, using df mount point " +
                s"$mountPoint on ${dfMounts(mountPoint)}")
            Some((mountPoint, lastPathSegment(dfMounts(mountPoint)), false))
          }
      }
    }

    val workingDirToMount = workingDirs.map { case workingDir @ (dir, _, _, _) =>
      workingDir -> resolveMount(dir)
    }

    workingDirToMount.flatMap(_._2).distinct.foreach {
      case (mountPoint, deviceName, sysfsResolved) =>
        var index = -1
        var maxLength = -1
        if (sysfsResolved) {
          index = blocks.indexOf(deviceName)
        } else {
          blocks.zipWithIndex.foreach(block => {
            if (deviceName.startsWith(block._1) && block._1.length > maxLength) {
              index = block._2
              maxLength = block._1.length
            }
          })
        }

        val newDeviceInfoFunc =
          new util.function.Function[String, DeviceInfo]() {
            override def apply(s: String): DeviceInfo = {
              val deviceInfo = new DeviceInfo(s)
              if (index < 0) {
                // device not found in /sys/block/
                deviceInfo.deviceStatAvailable = false
              }
              deviceInfo
            }
          }

        val deviceInfo =
          if (index >= 0) {
            deviceNameToDeviceInfo.computeIfAbsent(blocks(index), newDeviceInfoFunc)
          } else {
            deviceNameToDeviceInfo.computeIfAbsent(deviceName, newDeviceInfoFunc)
          }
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
            dirs.map { workingDir =>
              new File(workingDir._1.getCanonicalPath)
            }.toList,
            deviceInfo,
            conf)
          val (_, maxUsableSpace, threadCount, storageType) = dirs(0)
          diskInfo.configuredUsableSpace = maxUsableSpace
          diskInfo.totalSpace = maxUsableSpace
          diskInfo.threadCount = threadCount
          diskInfo.storageType = storageType
          deviceInfo.addDiskInfo(diskInfo)
          retDiskInfos.put(mountPoint, diskInfo)
        } else {
          logger.warn(
            s"Can't find mount point for ${dirs.map(_._1.getCanonicalPath).mkString(",")}")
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

  private val MOUNT_INFO_ESCAPE = """\\([0-7]{3})""".r

  private[meta] def readMountInfos(mountInfoPath: Path, charset: Charset): Seq[MountInfo] = {
    try {
      // Decoding with new String replaces malformed bytes instead of failing the whole read.
      new String(Files.readAllBytes(mountInfoPath), charset)
        .split("\n")
        .flatMap(parseMountInfo)
        .toSeq
    } catch {
      case e: IOException =>
        logger.warn(s"Failed to read $mountInfoPath, falling back to mounts reported by df.", e)
        Seq.empty
    }
  }

  private[meta] def parseMountInfo(line: String): Option[MountInfo] = {
    // 36 35 253:0 / /mnt/disk1 rw,noatime shared:1 - xfs /dev/mapper/vg0-lv0 rw
    // Fields are separated by single spaces; spaces inside a field are escaped as \040.
    val tokens = line.split(" ")
    // Optional fields such as shared:1 start at index 6 and end with "-".
    val separator = tokens.indexOf("-", 6)
    if (separator < 0 || separator + 2 >= tokens.length ||
      !tokens(0).matches("\\d+") || !tokens(1).matches("\\d+") ||
      !tokens(2).matches("\\d+:\\d+")) {
      None
    } else {
      Some(MountInfo(
        tokens(0).toInt,
        tokens(1).toInt,
        tokens(2),
        unescapeMountInfo(tokens(4)),
        unescapeMountInfo(tokens(separator + 2))))
    }
  }

  /** The kernel escapes space, tab, newline and backslash as \040, \011, \012 and \134. */
  private def unescapeMountInfo(field: String): String = {
    MOUNT_INFO_ESCAPE.replaceAllIn(
      field,
      m => Regex.quoteReplacement(Integer.parseInt(m.group(1), 8).toChar.toString))
  }

  /**
   * Walks the mount tree the way path lookup does, starting from the mounts whose
   * parent is not listed: at each mount, the child covering `path` with the shortest
   * mount point is the next one crossed. This picks the mount visible at `path`
   * regardless of the order of mountinfo lines, including mounts stacked on or
   * attached beneath the same mount point and mounts hidden by a mount on an
   * ancestor directory.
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
        val next = covering.minBy(_.mountPoint.length)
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
   * Resolves dev/block/<major:minor> under the sysfs root rather than anything
   * under /dev, so it also works in containers that do not expose the device
   * aliases.
   *
   * @return the candidate kernel block device names from the link target, the
   *         target's file name first then its parent's, e.g. Seq(vdb1, vdb) for
   *         a partition of vdb; None for devices without a block device, such as
   *         tmpfs, overlay or btrfs subvolumes
   */
  private def getKernelNames(
      sysDevBlockDir: Option[Path],
      majorMinor: String): Option[Seq[String]] = {
    sysDevBlockDir.flatMap { dir =>
      val link = dir.resolve(majorMinor)
      if (!Files.isSymbolicLink(link)) {
        None
      } else {
        try {
          // 253:0 -> ../../devices/virtual/block/dm-0
          val target = Files.readSymbolicLink(link)
          Option(target.getFileName).map { name =>
            name.toString +:
              Option(target.getParent).flatMap(p => Option(p.getFileName)).map(_.toString).toSeq
          }
        } catch {
          case e: IOException =>
            logger.warn(s"Failed to resolve $link, falling back to the mount source name.", e)
            None
        }
      }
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
