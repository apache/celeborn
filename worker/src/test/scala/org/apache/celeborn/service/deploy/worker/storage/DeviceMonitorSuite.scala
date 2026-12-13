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

import java.io.File
import java.nio.charset.{Charset, StandardCharsets}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.{ArrayList => jArrayList}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters._
import scala.collection.mutable.ListBuffer

import org.junit.Assert.assertEquals
import org.mockito.MockitoSugar._

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf.WORKER_DISK_MONITOR_CHECK_INTERVAL
import org.apache.celeborn.common.meta.{DeviceInfo, DiskInfo, DiskStatus}
import org.apache.celeborn.common.protocol.StorageInfo
import org.apache.celeborn.common.util.{JavaUtils, ThreadUtils, Utils}
import org.apache.celeborn.service.deploy.worker.WorkerSource

class DeviceMonitorSuite extends CelebornFunSuite {
  val dfCmd = "df -ah"
  val dfOut =
    """
      |Filesystem      Size  Used Avail  Use% Mounted on
      |devtmpfs         32G     0   32G    0% /dev
      |tmpfs            32G  108K   32G    1% /dev/shm
      |tmpfs            32G  672K   32G    1% /run
      |tmpfs            32G     0   32G    0% /sys/fs/cgroup
      |/dev/vda1       118G   43G   71G   38% /
      |tmpfs           6.3G     0  6.3G    0% /run/user/0
      |/dev/vda        1.8T   91G  1.7T    6% /mnt/disk1
      |/dev/vdb        1.8T   91G  1.7T    6% /mnt/disk2
      |tmpfs           6.3G     0  6.3G    0% /run/user/1001
      |""".stripMargin
  val dfOut2 =
    """
      |Filesystem      Size  Used Avail  Use% Mounted on
      |devtmpfs         32G     0   32G    0% /dev
      |tmpfs            32G  108K   32G    1% /dev/shm
      |tmpfs            32G  672K   32G    1% /run
      |tmpfs            32G     0   32G    0% /sys/fs/cgroup
      |/dev/vda1       118G   43G   71G   38% /
      |tmpfs           6.3G     0  6.3G    0% /run/user/0
      |/dev/vda        1.3T   95G  1.2T    7% /mnt/disk1
      |/dev/vdb        1.8T   91G  1.7T    6% /mnt/disk2
      |/dev/vda        1.3T   95G  1.2T    7% /mnt/disk3
      |/dev/vdb        1.8T   91G  1.7T    6% /mnt/disk4
      |/dev/vdb        1.8T   91G  1.7T    6% /mnt/disk5
      |tmpfs           6.3G     0  6.3G    0% /run/user/1001
      |""".stripMargin

  val sysBlockNames = Seq(
    "loop0",
    "loop1",
    "loop2",
    "loop3",
    "loop4",
    "loop5",
    "loop6",
    "loop7",
    "vda",
    "vdb")

  val dfBCmd1 = "df -B1 /mnt/disk1"
  val dfBCmd2 = "df -B1 /mnt/disk2"
  val dfBCmd3 = "df -B1 /mnt/disk3"
  val dfBCmd4 = "df -B1 /mnt/disk4"
  val dfBCmd5 = "df -B1 /mnt/disk5"

  val dfBOut1 =
    """
      |Filesystem     1B-blocks            Used          Available Use% Mounted on
      |/dev/vda   1395864371200    102005473280      1293858897920   7% /mnt/disk1
      |""".stripMargin
  val dfBOut2 =
    """
      |Filesystem     1B-blocks            Used          Available Use% Mounted on
      |/dev/vdb   1932735283200     97710505984      1835024777216   6% /mnt/disk2
      |""".stripMargin
  val dfBOut3 =
    """
      |Filesystem     1B-blocks            Used          Available Use% Mounted on
      |/dev/vda   1395864371200    102005473280      1293858897920   7% /mnt/disk3
      |""".stripMargin
  val dfBOut4 =
    """
      |Filesystem     1B-blocks            Used          Available Use% Mounted on
      |/dev/vdb   1932735283200     97710505984      1835024777216   6% /mnt/disk4
      |""".stripMargin
  val dfBOut5 =
    """
      |Filesystem     1B-blocks            Used          Available Use% Mounted on
      |/dev/vdb   1932735283200     97710505984      1835024777216   6% /mnt/disk5
      |""".stripMargin

  val dfBOut1DiskUsageInfo =
    DeviceMonitor.DiskUsageInfo(1395864371200L, 1293858897920L, 102005473280L, 7)
  val dfBOut2DiskUsageInfo =
    DeviceMonitor.DiskUsageInfo(1932735283200L, 1835024777216L, 97710505984L, 6)
  val dfBOut3DiskUsageInfo =
    DeviceMonitor.DiskUsageInfo(1395864371200L, 1293858897920L, 102005473280L, 7)
  val dfBOut4DiskUsageInfo =
    DeviceMonitor.DiskUsageInfo(1932735283200L, 1835024777216L, 97710505984L, 6)
  val dfBOut5DiskUsageInfo =
    DeviceMonitor.DiskUsageInfo(1932735283200L, 1835024777216L, 97710505984L, 6)

  val dirs = new jArrayList[File]()
  val workingDir1 = ListBuffer[File](new File("/mnt/disk1/data1"))
  val workingDir2 = ListBuffer[File](new File("/mnt/disk1/data2"))
  val workingDir3 = ListBuffer[File](new File("/mnt/disk2/data3"))
  val workingDir4 = ListBuffer[File](new File("/mnt/disk2/data4"))
  dirs.addAll(workingDir1.asJava)
  dirs.addAll(workingDir2.asJava)
  dirs.addAll(workingDir3.asJava)
  dirs.addAll(workingDir4.asJava)

  val dirs2 = new jArrayList[File]()
  dirs2.add(new File("/mnt/disk1/data1"))
  dirs2.add(new File("/mnt/disk2/data1"))
  dirs2.add(new File("/mnt/disk3/data1"))
  dirs2.add(new File("/mnt/disk4/data1"))
  dirs2.add(new File("/mnt/disk5/data1"))

  // A fake sysfs tree so device discovery does not read the test host's /sys.
  val sysRoot = Files.createTempDirectory("celeborn-device-monitor")
  val sysBlockDir = Files.createDirectories(sysRoot.resolve("sys").resolve("block"))
  sysBlockNames.foreach(name => Files.createDirectory(sysBlockDir.resolve(name)))
  Files.createDirectories(sysRoot.resolve("sys").resolve("dev").resolve("block"))

  override def afterAll(): Unit = {
    try JavaUtils.deleteRecursively(sysRoot.toFile)
    finally super.afterAll()
  }

  val conf = new CelebornConf()
  conf.set(WORKER_DISK_MONITOR_CHECK_INTERVAL.key, "3600s")
  conf.set(CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key, sysBlockDir.toString)
  val workerSource = new WorkerSource(conf)
  val workerSource2 = new WorkerSource(conf)

  val storageManager = mock[DeviceObserver]
  val storageManager2 = mock[DeviceObserver]

  var (deviceInfos, diskInfos): (
      java.util.Map[String, DeviceInfo],
      java.util.Map[String, DiskInfo]) = (null, null)
  var (deviceInfos2, diskInfos2): (
      java.util.Map[String, DeviceInfo],
      java.util.Map[String, DiskInfo]) = (null, null)

  // A non-existent path makes device names come from df instead of the test host's mounts.
  val missingMountInfo = Paths.get("/nonexistent/proc/self/mountinfo")

  withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
    when(Utils.runCommand(dfCmd)) thenReturn dfOut
    val (tdeviceInfos, tdiskInfos) = DeviceInfo.getDeviceAndDiskInfos(
      dirs.asScala.toArray.map(f =>
        (f, Long.MaxValue, 1, StorageInfo.Type.HDD)),
      conf,
      mountInfoPath = missingMountInfo,
      pathCharset = UTF_8)
    deviceInfos = tdeviceInfos
    diskInfos = tdiskInfos
    when(Utils.runCommand(dfCmd)) thenReturn dfOut2
    val (tdeviceInfos2, tdiskInfos2) =
      DeviceInfo.getDeviceAndDiskInfos(
        dirs2.asScala.toArray.map(f =>
          (f, Int.MaxValue.toLong, 8, StorageInfo.Type.SSD)),
        conf,
        mountInfoPath = missingMountInfo,
        pathCharset = UTF_8)
    deviceInfos2 = tdeviceInfos2
    diskInfos2 = tdiskInfos2
  }

  val deviceMonitor =
    new LocalDeviceMonitor(conf, storageManager, deviceInfos, diskInfos, workerSource)
  val deviceMonitor2 =
    new LocalDeviceMonitor(conf, storageManager2, deviceInfos2, diskInfos2, workerSource2)

  val vdaDeviceInfo = new DeviceInfo("vda")
  val vdbDeviceInfo = new DeviceInfo("vdb")

  test("init") {
    withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
      withObjectMocked[org.apache.celeborn.service.deploy.worker.storage.DeviceMonitor.type] {
        when(Utils.runCommand(dfCmd)) thenReturn dfOut

        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk1"))).thenReturn(
          dfBOut1DiskUsageInfo)
        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk2"))).thenReturn(
          dfBOut2DiskUsageInfo)

        deviceMonitor.init()

        assertEquals(2, deviceMonitor.observedDevices.size())

        assert(deviceMonitor.observedDevices.containsKey(vdaDeviceInfo))
        assert(deviceMonitor.observedDevices.containsKey(vdbDeviceInfo))

        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).diskInfos.size, 1)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).diskInfos.size, 1)

        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).diskInfos.containsKey("/mnt/disk1"))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).diskInfos.containsKey("/mnt/disk2"))

        assertEquals(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).diskInfos.get("/mnt/disk1").dirs(0),
          new File("/mnt/disk1/data1"))
        assertEquals(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).diskInfos.get("/mnt/disk1").dirs(1),
          new File("/mnt/disk1/data2"))
        assertEquals(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).diskInfos.get("/mnt/disk2").dirs(0),
          new File("/mnt/disk2/data3"))
        assertEquals(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).diskInfos.get("/mnt/disk2").dirs(1),
          new File("/mnt/disk2/data4"))

        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 1)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 1)
      }
    }
  }

  test("register/unregister/notify/report") {
    withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
      withObjectMocked[org.apache.celeborn.service.deploy.worker.storage.DeviceMonitor.type] {
        when(Utils.runCommand(dfCmd)) thenReturn dfOut

        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk1"))).thenReturn(
          dfBOut1DiskUsageInfo)
        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk2"))).thenReturn(
          dfBOut2DiskUsageInfo)

        deviceMonitor.init()

        val fw1 = mock[PartitionDataWriter]
        val fw2 = mock[PartitionDataWriter]
        val fw3 = mock[PartitionDataWriter]
        val fw4 = mock[PartitionDataWriter]

        val f1 = new File("/mnt/disk1/data1/f1")
        val f2 = new File("/mnt/disk1/data2/f2")
        val f3 = new File("/mnt/disk2/data3/f3")
        val f4 = new File("/mnt/disk2/data4/f4")
        when(fw1.getFilePath).thenReturn(f1.getAbsolutePath)
        when(fw2.getFilePath).thenReturn(f2.getAbsolutePath)
        when(fw3.getFilePath).thenReturn(f3.getAbsolutePath)
        when(fw4.getFilePath).thenReturn(f4.getAbsolutePath)

        deviceMonitor.registerFileWriter(fw1, f1.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw2, f2.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw3, f3.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw4, f4.getAbsolutePath)

        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 3)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 3)
        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(fw1))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(fw2))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(fw3))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(fw4))

        deviceMonitor.unregisterFileWriter(fw1)
        deviceMonitor.unregisterFileWriter(fw3)
        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 2)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 2)
        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(fw2))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(fw4))

        val df1 = mock[LocalFlusher]
        val df2 = mock[LocalFlusher]
        val df3 = mock[LocalFlusher]
        val df4 = mock[LocalFlusher]

        when(df1.stopFlag).thenReturn(new AtomicBoolean(false))
        when(df2.stopFlag).thenReturn(new AtomicBoolean(false))
        when(df3.stopFlag).thenReturn(new AtomicBoolean(false))
        when(df4.stopFlag).thenReturn(new AtomicBoolean(false))

        when(df1.mountPoint).thenReturn("/mnt/disk1")
        when(df2.mountPoint).thenReturn("/mnt/disk1")
        when(df3.mountPoint).thenReturn("/mnt/disk2")
        when(df4.mountPoint).thenReturn("/mnt/disk2")

        deviceMonitor.registerFlusher(df1)
        deviceMonitor.registerFlusher(df2)
        deviceMonitor.registerFlusher(df3)
        deviceMonitor.registerFlusher(df4)
        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 4)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 4)
        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(df1))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(df2))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(df3))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(df4))

        deviceMonitor.unregisterFlusher(df1)
        deviceMonitor.unregisterFlusher(df3)
        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 3)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 3)
        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(df2))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(df4))

        when(fw2.notifyError("vda", DiskStatus.CRITICAL_ERROR))
          .thenAnswer((a: String, b: List[File]) => {
            deviceMonitor.unregisterFileWriter(fw2)
          })
        when(fw4.notifyError("vdb", DiskStatus.CRITICAL_ERROR))
          .thenAnswer((a: String, b: List[File]) => {
            deviceMonitor.unregisterFileWriter(fw4)
          })
        when(df2.notifyError("vda", DiskStatus.CRITICAL_ERROR))
          .thenAnswer((a: String, b: List[File]) => {
            df2.stopFlag.set(true)
          })
        when(df4.notifyError("vdb", DiskStatus.CRITICAL_ERROR))
          .thenAnswer((a: String, b: List[File]) => {
            df4.stopFlag.set(true)
          })

        deviceMonitor.observedDevices
          .get(vdaDeviceInfo)
          .notifyObserversOnError(List("/mnt/disk1"), DiskStatus.IO_HANG)
        deviceMonitor.observedDevices
          .get(vdbDeviceInfo)
          .notifyObserversOnError(List("/mnt/disk2"), DiskStatus.IO_HANG)
        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 3)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 3)
        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(df2))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(df4))

        deviceMonitor.registerFileWriter(fw1, f1.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw2, f2.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw3, f3.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw4, f4.getAbsolutePath)

        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 4)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 4)
      }
    }
  }

  test("tryWithTimeoutAndCallback") {
    val pool = Option(DeviceMonitor.deviceCheckThreadPool).getOrElse {
      // Initialize a temporary pool for test
      ThreadUtils.newDaemonCachedThreadPool("test-worker-device-checker")
    }

    val fn = (i: Int) => {
      0 until 100 foreach (x => {
        // scalastyle:off println
        println(i + Thread.currentThread().getName)
        Thread.sleep(2000)
        // scalastyle:on println
      })
      true
    }
    0 until 3 foreach (i => {
      val result = Utils.tryWithTimeoutAndCallback({
        fn(i)
      })(false)(pool, 1000)
      assert(!result)
    })
    pool.shutdownNow()
  }

  test("monitor non-critical error metrics") {
    withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
      withObjectMocked[org.apache.celeborn.service.deploy.worker.storage.DeviceMonitor.type] {
        when(Utils.runCommand(dfCmd)) thenReturn dfOut

        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk1"))).thenReturn(
          dfBOut1DiskUsageInfo)
        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk2"))).thenReturn(
          dfBOut2DiskUsageInfo)

        deviceMonitor.init()

        val device1 = deviceMonitor.observedDevices.values().asScala.head
        val mountPoints1 = device1.diskInfos.keySet().asScala.toList

        device1.notifyObserversOnNonCriticalError(mountPoints1, DiskStatus.READ_OR_WRITE_FAILURE)
        device1.notifyObserversOnNonCriticalError(mountPoints1, DiskStatus.IO_HANG)
        val deviceMonitorMetrics =
          workerSource.gauges().filter(_.name.startsWith("Device_" + device1.deviceInfo.name))
            .sortBy(_.name)

        assertEquals("Device_vda_IoHang_Count", deviceMonitorMetrics.head.name)
        assertEquals("Device_vda_ReadOrWriteFailure_Count", deviceMonitorMetrics.last.name)
        assertEquals(1, deviceMonitorMetrics.head.gauge.getValue)
        assertEquals(1, deviceMonitorMetrics.last.gauge.getValue)

        device1.notifyObserversOnNonCriticalError(mountPoints1, DiskStatus.READ_OR_WRITE_FAILURE)
        device1.notifyObserversOnNonCriticalError(mountPoints1, DiskStatus.IO_HANG)
        assertEquals(2, deviceMonitorMetrics.head.gauge.getValue)
        assertEquals(2, deviceMonitorMetrics.last.gauge.getValue)
      }
    }
  }

  test("monitor device usage metrics") {

    withObjectMocked[org.apache.celeborn.service.deploy.worker.storage.DeviceMonitor.type] {
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk1"))).thenReturn(
        dfBOut1DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk2"))).thenReturn(
        dfBOut2DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk3"))).thenReturn(
        dfBOut3DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk4"))).thenReturn(
        dfBOut4DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk5"))).thenReturn(
        dfBOut5DiskUsageInfo)

      deviceMonitor2.init()

      val metrics1 = workerSource2.gauges().filter(
        _.name.startsWith(WorkerSource.DEVICE_OS_TOTAL_CAPACITY)).sortBy(_.labels("device"))
      val metrics2 = workerSource2.gauges().filter(
        _.name.startsWith(WorkerSource.DEVICE_OS_FREE_CAPACITY)).sortBy(_.labels("device"))
      val metrics3 = workerSource2.gauges().filter(
        _.name.startsWith(WorkerSource.DEVICE_CELEBORN_TOTAL_CAPACITY)).sortBy(_.labels("device"))
      val metrics4 = workerSource2.gauges().filter(
        _.name.startsWith(WorkerSource.DEVICE_CELEBORN_FREE_CAPACITY)).sortBy(_.labels("device"))

      assertEquals("vda", metrics1.head.labels("device"))
      assertEquals(1395864371200L, metrics1.head.gauge.getValue)
      assertEquals("vdb", metrics1.last.labels("device"))
      assertEquals(1932735283200L, metrics1.last.gauge.getValue)

      assertEquals("vda", metrics2.head.labels("device"))
      assertEquals(1293858897920L, metrics2.head.gauge.getValue)
      assertEquals("vdb", metrics2.last.labels("device"))
      assertEquals(1835024777216L, metrics2.last.gauge.getValue)

      assertEquals("vda", metrics3.head.labels("device"))
      assertEquals(Int.MaxValue.toLong * 2, metrics3.head.gauge.getValue)
      assertEquals("vdb", metrics3.last.labels("device"))
      assertEquals(Int.MaxValue.toLong * 3, metrics3.last.gauge.getValue)

      // test if metrics will change when disk usage change
      diskInfos2.values().asScala.foreach(diskInfo => diskInfo.setUsableSpace(1024))
      assertEquals("vda", metrics4.head.labels("device"))
      assertEquals(1024L * 2, metrics4.head.gauge.getValue)
      assertEquals("vdb", metrics4.last.labels("device"))
      assertEquals(1024L * 3, metrics4.last.gauge.getValue)

      val dfBOut6DiskUsageInfo =
        DeviceMonitor.DiskUsageInfo(1395864371200L, 1264867868672L, 130996502528L, 9)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk1"))).thenReturn(
        dfBOut6DiskUsageInfo)
      assertEquals(1264867868672L, metrics2.head.gauge.getValue)
    }
  }

  test("monitor disk status metrics") {
    withObjectMocked[org.apache.celeborn.service.deploy.worker.storage.DeviceMonitor.type] {
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk1"))).thenReturn(
        dfBOut1DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk2"))).thenReturn(
        dfBOut2DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk3"))).thenReturn(
        dfBOut3DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk4"))).thenReturn(
        dfBOut4DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk5"))).thenReturn(
        dfBOut5DiskUsageInfo)

      deviceMonitor2.init()

      val unhealthyDiskCountMetrics =
        workerSource2.gauges().filter(_.name == WorkerSource.UNHEALTHY_DISK_COUNT)
      assertEquals(1, unhealthyDiskCountMetrics.size)
      assertEquals(0, unhealthyDiskCountMetrics.head.gauge.getValue)

      val diskStatusMetrics = workerSource2.gauges()
        .filter(_.name == WorkerSource.DISK_STATUS)
        .sortBy(_.labels("mountpoint"))
      assertEquals(5, diskStatusMetrics.size)
      diskStatusMetrics.foreach { m =>
        assertEquals(DiskStatus.HEALTHY.getValue, m.gauge.getValue)
      }

      // mark one disk unhealthy, only its own gauge and the aggregate count should change
      diskInfos2.get("/mnt/disk3").setStatus(DiskStatus.READ_OR_WRITE_FAILURE)
      assertEquals(1, unhealthyDiskCountMetrics.head.gauge.getValue)
      diskStatusMetrics.foreach { m =>
        if (m.labels("mountpoint") == "/mnt/disk3") {
          assertEquals(DiskStatus.READ_OR_WRITE_FAILURE.getValue, m.gauge.getValue)
        } else {
          assertEquals(DiskStatus.HEALTHY.getValue, m.gauge.getValue)
        }
      }

      // recover, the aggregate count should drop back to 0
      diskInfos2.get("/mnt/disk3").setStatus(DiskStatus.HEALTHY)
      assertEquals(0, unhealthyDiskCountMetrics.head.gauge.getValue)
    }
  }

  val dfMapperOut =
    """
      |Filesystem      Size  Used Avail  Use% Mounted on
      |/dev/vda1       118G   43G   71G   38% /
      |/dev/mapper/vg0-lv0  1.8T   91G  1.7T    6% /mnt/disk1
      |/dev/mapper/vg1-lv1  1.8T   91G  1.7T    6% /mnt/disk2
      |""".stripMargin
  val mapperMountInfo =
    """22 1 252:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw
      |30 22 253:0 / /mnt/disk1 rw,relatime shared:2 - xfs /dev/mapper/vg0-lv0 rw
      |31 22 253:1 / /mnt/disk2 rw,relatime shared:3 - xfs /dev/mapper/vg1-lv1 rw
      |""".stripMargin
  val sysDevBlockLinks: Seq[(String, String)] = Seq(
    "252:0" -> "../../devices/pci0000:00/0000:00:04.0/virtio1/block/vda",
    "252:1" -> "../../devices/pci0000:00/0000:00:04.0/virtio1/block/vda/vda1",
    "252:16" -> "../../devices/pci0000:00/0000:00:05.0/virtio2/block/vdb",
    "252:17" -> "../../devices/pci0000:00/0000:00:05.0/virtio2/block/vdb/vdb1",
    "252:18" -> "../../devices/pci0000:00/0000:00:05.0/virtio2/block/vdb/vdb2",
    "253:0" -> "../../devices/virtual/block/dm-0",
    "253:1" -> "../../devices/virtual/block/dm-1")

  /**
   * @param mountInfo mountinfo content to write under `root`; `None` writes no
   *                  file, but a file already present under `root` is still read
   */
  private def getDeviceAndDiskInfosWith(
      mountInfo: Option[String],
      sysBlock: Seq[String] = Seq("loop0", "loop1", "vda", "vdb", "dm-0", "dm-1"),
      sysDevBlock: Seq[(String, String)] = sysDevBlockLinks,
      df: String = dfMapperOut,
      workingDirs: Seq[File] = dirs.asScala.toSeq,
      sysDir: String = "sys",
      root: Option[Path] = None,
      pathCharset: Charset = UTF_8)
      : (java.util.Map[String, DeviceInfo], java.util.Map[String, DiskInfo]) = {
    val hostRoot = root.getOrElse(Files.createTempDirectory("celeborn-device-info"))
    try {
      val mountInfoPath = hostRoot.resolve("mountinfo")
      mountInfo.foreach(content => Files.write(mountInfoPath, content.getBytes(UTF_8)))
      val sysBlockDir = Files.createDirectories(hostRoot.resolve(sysDir).resolve("block"))
      sysBlock.foreach(name => Files.createDirectory(sysBlockDir.resolve(name)))
      val sysDevBlockDir =
        Files.createDirectories(sysBlockDir.getParent.resolve("dev").resolve("block"))
      sysDevBlock.foreach { case (majorMinor, target) =>
        Files.createSymbolicLink(sysDevBlockDir.resolve(majorMinor), Paths.get(target))
      }
      val sysConf = new CelebornConf()
      sysConf.set(CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key, sysBlockDir.toString)
      var result: (java.util.Map[String, DeviceInfo], java.util.Map[String, DiskInfo]) = null
      withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
        when(Utils.runCommand(dfCmd)) thenReturn df
        result = DeviceInfo.getDeviceAndDiskInfos(
          workingDirs.map(f => (f, Long.MaxValue, 1, StorageInfo.Type.HDD)),
          sysConf,
          mountInfoPath = mountInfoPath,
          pathCharset = pathCharset)
      }
      result
    } finally {
      if (root.isEmpty) {
        JavaUtils.deleteRecursively(hostRoot.toFile)
      }
    }
  }

  private def assertDiskOnDevice(
      deviceInfos: java.util.Map[String, DeviceInfo],
      diskInfos: java.util.Map[String, DiskInfo],
      mountPoint: String,
      deviceName: String,
      deviceStatAvailable: Boolean = true): Unit = {
    val deviceInfo = deviceInfos.get(deviceName)
    assert(deviceInfo != null, s"$deviceName not in $deviceInfos")
    assertEquals(deviceStatAvailable, deviceInfo.deviceStatAvailable)
    val diskInfo = diskInfos.get(mountPoint)
    assert(diskInfo != null, s"$mountPoint not in $diskInfos")
    assertEquals(deviceInfo, diskInfo.deviceInfo)
  }

  private def assertDmDevicesResolved(
      deviceInfos: java.util.Map[String, DeviceInfo],
      diskInfos: java.util.Map[String, DiskInfo]): Unit = {
    assertEquals(2, deviceInfos.size())
    assertEquals(2, diskInfos.size())
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "dm-0")
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "dm-1")
  }

  test("device mapper mounts resolve to dm block devices by major:minor") {
    val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(Some(mapperMountInfo))
    assertDmDevicesResolved(deviceInfos, diskInfos)
  }

  test("LVM VG/LV mounts resolve to dm block devices by major:minor") {
    val mountInfo =
      """22 1 252:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw
        |30 22 253:0 / /mnt/disk1 rw,relatime shared:2 - xfs /dev/vg0/lv0 rw
        |31 22 253:1 / /mnt/disk2 rw,relatime shared:3 - xfs /dev/vg1/lv1 rw
        |""".stripMargin
    val df =
      """
        |Filesystem      Size  Used Avail  Use% Mounted on
        |/dev/vda1       118G   43G   71G   38% /
        |/dev/vg0/lv0    1.8T   91G  1.7T    6% /mnt/disk1
        |/dev/vg1/lv1    1.8T   91G  1.7T    6% /mnt/disk2
        |""".stripMargin
    val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(Some(mountInfo), df = df)
    assertDmDevicesResolved(deviceInfos, diskInfos)
  }

  test("partition mounts via udev aliases resolve to parent block device by major:minor") {
    val mountInfo =
      """22 1 252:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw
        |30 22 252:17 / /mnt/disk1 rw,relatime shared:2 - xfs /dev/disk/by-label/data1 rw
        |31 22 252:18 / /mnt/disk2 rw,relatime shared:3 - xfs /dev/disk/by-label/data2 rw
        |""".stripMargin
    val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(Some(mountInfo))
    assertEquals(1, deviceInfos.size())
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "vdb")
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "vdb")
  }

  test("mount stacked on a mount point resolves to the top mount listed later") {
    // 40 is mounted on top of 32, both on /mnt/disk1.
    val mountInfo =
      """22 1 252:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw
        |32 22 253:1 / /mnt/disk1 rw,relatime shared:2 - xfs /dev/mapper/vg1-lv1 rw
        |31 22 252:16 / /mnt/disk2 rw,relatime shared:3 - xfs /dev/vdb rw
        |40 32 253:0 / /mnt/disk1 rw,relatime shared:4 - xfs /dev/mapper/vg0-lv0 rw
        |""".stripMargin
    val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(Some(mountInfo))
    assertEquals(2, deviceInfos.size())
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "dm-0")
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "vdb")
  }

  test("mount attached beneath a mount point resolves to the top mount listed first") {
    // 40 is attached beneath 30 with MOVE_MOUNT_BENEATH, so 30 stays visible and is
    // reparented to 40, but 40 is listed after it.
    val mountInfo =
      """22 1 252:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw
        |30 40 253:0 / /mnt/disk1 rw,relatime shared:2 - xfs /dev/mapper/vg0-lv0 rw
        |31 22 252:16 / /mnt/disk2 rw,relatime shared:3 - xfs /dev/vdb rw
        |40 22 253:1 / /mnt/disk1 rw,relatime shared:4 - xfs /dev/mapper/vg1-lv1 rw
        |""".stripMargin
    val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(Some(mountInfo))
    assertEquals(2, deviceInfos.size())
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "dm-0")
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "vdb")
  }

  test("mount on an ancestor directory hides mounts below it") {
    // 41 is mounted on /mnt after 30 and 31, hiding /mnt/disk1 and /mnt/disk2.
    val mountInfo =
      """22 1 252:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw
        |30 22 253:0 / /mnt/disk1 rw,relatime shared:2 - xfs /dev/mapper/vg0-lv0 rw
        |31 22 253:1 / /mnt/disk2 rw,relatime shared:3 - xfs /dev/mapper/vg1-lv1 rw
        |41 22 252:16 / /mnt rw,relatime shared:4 - xfs /dev/vdb rw
        |""".stripMargin
    val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(Some(mountInfo))
    assertEquals(1, deviceInfos.size())
    assertEquals(1, diskInfos.size())
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt", "vdb")
    assertEquals(4, diskInfos.get("/mnt").dirs.size)
  }

  test("mount point with whitespace resolves by the unescaped mountinfo path") {
    val mountInfo =
      """22 1 252:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw
        |30 22 253:0 / /mnt/shuffle\040data rw,relatime shared:2 - xfs /dev/mapper/vg0-lv0 rw
        |31 22 253:1 / /mnt/disk2 rw,relatime shared:3 - xfs /dev/mapper/vg1-lv1 rw
        |""".stripMargin
    val df =
      """
        |Filesystem      Size  Used Avail  Use% Mounted on
        |/dev/vda1       118G   43G   71G   38% /
        |/dev/mapper/vg0-lv0  1.8T   91G  1.7T    6% /mnt/shuffle data
        |/dev/mapper/vg1-lv1  1.8T   91G  1.7T    6% /mnt/disk2
        |""".stripMargin
    val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(
      Some(mountInfo),
      df = df,
      workingDirs = Seq(new File("/mnt/shuffle data/data1"), new File("/mnt/disk2/data3")))
    assertEquals(2, deviceInfos.size())
    assertEquals(2, diskInfos.size())
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/shuffle data", "dm-0")
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "dm-1")
  }

  test("sysfs-resolved kernel name matches a block device exactly") {
    // dm-10 must not be attributed to dm-1 by prefix matching: the link target is
    // authoritative even when the configured sysfs view does not list dm-10.
    val mountInfo =
      """22 1 252:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw
        |30 22 253:10 / /mnt/disk1 rw,relatime shared:2 - xfs /dev/mapper/vg0-lv0 rw
        |""".stripMargin
    val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(
      Some(mountInfo),
      sysBlock = Seq("dm-1", "vda"),
      sysDevBlock = Seq("253:10" -> "../../devices/virtual/block/dm-10"),
      workingDirs = Seq(new File("/mnt/disk1/data1")))
    assertEquals(1, deviceInfos.size())
    assert(!deviceInfos.containsKey("dm-1"))
    assertDiskOnDevice(
      deviceInfos,
      diskInfos,
      "/mnt/disk1",
      "dm-10",
      deviceStatAvailable = false)
  }

  test("NVMe partition resolves to parent block device by major:minor") {
    val mountInfo =
      """22 1 252:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw
        |30 22 259:1 / /mnt/disk1 rw,relatime shared:2 - xfs /dev/disk/by-uuid/xxx rw
        |""".stripMargin
    val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(
      Some(mountInfo),
      sysBlock = Seq("nvme0n1", "vda"),
      sysDevBlock = Seq(
        "259:1" -> "../../devices/pci0000:00/0000:00:1d.0/0000:3d:00.0/nvme/nvme0/nvme0n1/nvme0n1p1"),
      workingDirs = Seq(new File("/mnt/disk1/data1")))
    assertEquals(1, deviceInfos.size())
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "nvme0n1")
  }

  test("mounts without a block device major:minor fall back to the mount source name") {
    val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(
      Some(mapperMountInfo),
      sysDevBlock = sysDevBlockLinks.filterNot(_._1 == "253:1"))
    assertEquals(2, deviceInfos.size())
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "dm-0")
    assertDiskOnDevice(
      deviceInfos,
      diskInfos,
      "/mnt/disk2",
      "vg1-lv1",
      deviceStatAvailable = false)
  }

  test("unreadable mountinfo falls back to df") {
    val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(None)
    assertEquals(2, deviceInfos.size())
    assertDiskOnDevice(
      deviceInfos,
      diskInfos,
      "/mnt/disk1",
      "vg0-lv0",
      deviceStatAvailable = false)
    assertDiskOnDevice(
      deviceInfos,
      diskInfos,
      "/mnt/disk2",
      "vg1-lv1",
      deviceStatAvailable = false)
  }

  test("discovery and monitoring use the configured sysfs view") {
    val root = Files.createTempDirectory("celeborn-device-info")
    try {
      val sysDir = "host/sys"
      val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(
        Some(mapperMountInfo),
        sysDir = sysDir,
        root = Some(root))
      assertDmDevicesResolved(deviceInfos, diskInfos)

      val sysConf = new CelebornConf()
      sysConf.set(
        CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key,
        root.resolve(sysDir).resolve("block").toString)
      Files.createFile(root.resolve(sysDir).resolve("block").resolve("dm-0").resolve("stat"))
      val observedDevice =
        new ObservedDevice(deviceInfos.get("dm-0"), sysConf, workerSource)
      assert(observedDevice.statFile.exists())
    } finally {
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  test("mountinfo decodes mount points with the filesystem charset") {
    // The kernel writes raw path bytes; /mnt/café in ISO-8859-1 is 0xE9, which is
    // not valid UTF-8. Decoding with UTF-8 would produce a replacement character
    // and attribute the working dir to the root mount's disk instead.
    val pathCharset = Option(System.getProperty("sun.jnu.encoding"))
      .map(Charset.forName)
      .getOrElse(Charset.defaultCharset())
    assume(
      pathCharset.newEncoder().canEncode('é'),
      "getCanonicalPath re-encodes the working dir bytes with the JVM path " +
        "charset, which cannot encode é")
    val root = Files.createTempDirectory("celeborn-device-info")
    try {
      val bytes = "22 1 252:1 / / rw,relatime - ext4 /dev/vda1 rw\n".getBytes(
        StandardCharsets.ISO_8859_1) ++
        "30 22 253:0 / /mnt/caf".getBytes(StandardCharsets.ISO_8859_1) ++
        Array[Byte](0xE9.toByte) ++
        " rw,relatime - xfs /dev/mapper/vg0-lv0 rw\n".getBytes(StandardCharsets.ISO_8859_1)
      Files.write(root.resolve("mountinfo"), bytes)
      val (deviceInfos, diskInfos) = getDeviceAndDiskInfosWith(
        None,
        workingDirs = Seq(new File("/mnt/café/shuffle")),
        root = Some(root),
        pathCharset = StandardCharsets.ISO_8859_1)
      assertEquals(1, deviceInfos.size())
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/café", "dm-0")
      assert(!diskInfos.containsKey("/"))
    } finally {
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  test("missing dev block dir falls back to mount source names") {
    // Only <root>/sys/block is mounted; <root>/sys/dev/block is absent, so
    // major:minor cannot be resolved and the mount source name is used.
    val root = Files.createTempDirectory("celeborn-device-info")
    try {
      val mountInfoPath = root.resolve("mountinfo")
      Files.write(mountInfoPath, mapperMountInfo.getBytes(UTF_8))
      val sysBlockDir = Files.createDirectories(root.resolve("sys").resolve("block"))
      Seq("dm-0", "dm-1", "vda").foreach(name =>
        Files.createDirectory(sysBlockDir.resolve(name)))
      val sysConf = new CelebornConf()
      sysConf.set(CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key, sysBlockDir.toString)
      var deviceInfos: java.util.Map[String, DeviceInfo] = null
      var diskInfos: java.util.Map[String, DiskInfo] = null
      val appender = new LogAppender("missing dev/block")
      withLogAppender(appender) {
        withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
          when(Utils.runCommand(dfCmd)) thenReturn dfMapperOut
          val (tdeviceInfos, tdiskInfos) = DeviceInfo.getDeviceAndDiskInfos(
            dirs.asScala.toSeq.map(f => (f, Long.MaxValue, 1, StorageInfo.Type.HDD)),
            sysConf,
            mountInfoPath = mountInfoPath,
            pathCharset = UTF_8)
          deviceInfos = tdeviceInfos
          diskInfos = tdiskInfos
        }
      }
      assert(appender.loggingEvents.exists(event =>
        event.getRenderedMessage.contains(
          "is not a directory; block devices are resolved by mount source name")))
      assertEquals(2, deviceInfos.size())
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk1",
        "vg0-lv0",
        deviceStatAvailable = false)
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk2",
        "vg1-lv1",
        deviceStatAvailable = false)
    } finally {
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  test("missing configured sys block dir lists no devices") {
    val root = Files.createTempDirectory("celeborn-device-info")
    try {
      val mountInfoPath = root.resolve("mountinfo")
      Files.write(mountInfoPath, mapperMountInfo.getBytes(UTF_8))
      val sysConf = new CelebornConf()
      sysConf.set(
        CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key,
        root.resolve("nonexistent/sys/block").toString)
      var deviceInfos: java.util.Map[String, DeviceInfo] = null
      var diskInfos: java.util.Map[String, DiskInfo] = null
      val appender = new LogAppender("missing sys/block dir")
      withLogAppender(appender) {
        withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
          when(Utils.runCommand(dfCmd)) thenReturn dfMapperOut
          val (tdeviceInfos, tdiskInfos) = DeviceInfo.getDeviceAndDiskInfos(
            dirs.asScala.toSeq.map(f => (f, Long.MaxValue, 1, StorageInfo.Type.HDD)),
            sysConf,
            mountInfoPath = mountInfoPath,
            pathCharset = UTF_8)
          deviceInfos = tdeviceInfos
          diskInfos = tdiskInfos
        }
      }
      assert(appender.loggingEvents.exists(event =>
        event.getRenderedMessage.contains(
          "No block devices listed") && event.getRenderedMessage.contains(
          "device monitoring is unavailable for all disks")))
      assertEquals(2, deviceInfos.size())
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk1",
        "vg0-lv0",
        deviceStatAvailable = false)
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk2",
        "vg1-lv1",
        deviceStatAvailable = false)
    } finally {
      JavaUtils.deleteRecursively(root.toFile)
    }
  }
}
