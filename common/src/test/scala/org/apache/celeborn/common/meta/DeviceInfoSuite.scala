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

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util

import org.apache.celeborn.CelebornFunSuite

class DeviceInfoSuite extends CelebornFunSuite {

  test("test getMountPoint") {
    val mountPoints = new util.HashSet[String]()
    mountPoints.add("/")
    mountPoints.add("/mnt/disk1")
    mountPoints.add("/mnt/disk2")
    mountPoints.add("/data")

    assert(DeviceInfo.getMountPoint("/mnt/disk1/data", mountPoints) === "/mnt/disk1")
    assert(DeviceInfo.getMountPoint("/mnt/disk1/data", mountPoints) === "/mnt/disk1")
    assert(DeviceInfo.getMountPoint("/mnt/disk2/data", mountPoints) === "/mnt/disk2")
    assert(DeviceInfo.getMountPoint("/mnt/disk3/data", mountPoints) === "/")
    assert(DeviceInfo.getMountPoint("/data", mountPoints) === "/data")
    assert(DeviceInfo.getMountPoint("/data/data", mountPoints) === "/data")
    assert(DeviceInfo.getMountPoint("/data1/data", mountPoints) === "/")
  }

  test("test parseMountInfo") {
    assert(DeviceInfo.parseMountInfo(
      "36 35 253:0 / /mnt/disk1 rw,noatime shared:1 master:2 - xfs /dev/mapper/vg0-lv0 rw") ===
      Some(DeviceInfo.MountInfo(36, 35, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")))
    assert(DeviceInfo.parseMountInfo(
      "36 35 8:1 / /mnt/a\\040b\\011c\\012d\\134e rw - ext4 /dev/my\\040disk rw") ===
      Some(DeviceInfo.MountInfo(36, 35, "8:1", "/mnt/a b\tc\nd\\e", "/dev/my disk")))
    assert(DeviceInfo.parseMountInfo("36 35 0:52 / /proc rw - proc proc rw").map(_.source) ===
      Some("proc"))
    assert(DeviceInfo.parseMountInfo("").isEmpty)
    assert(DeviceInfo.parseMountInfo("36 35 253:0 / /mnt/disk1 rw shared:1 xfs").isEmpty)
    assert(DeviceInfo.parseMountInfo("x 35 253:0 / /mnt/disk1 rw - xfs /dev/vdb rw").isEmpty)
  }

  test("test getVisibleMount") {
    val root = DeviceInfo.MountInfo(22, 1, "252:1", "/", "/dev/vda1")
    val disk1 = DeviceInfo.MountInfo(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")
    val disk10 = DeviceInfo.MountInfo(31, 22, "253:1", "/mnt/disk10", "/dev/mapper/vg1-lv1")
    val mounts = Seq(root, disk1, disk10)

    assert(DeviceInfo.getVisibleMount("/mnt/disk1", mounts) === Some(disk1))
    assert(DeviceInfo.getVisibleMount("/mnt/disk1/data", mounts) === Some(disk1))
    assert(DeviceInfo.getVisibleMount("/mnt/disk10/data", mounts) === Some(disk10))
    assert(DeviceInfo.getVisibleMount("/mnt/disk2/data", mounts) === Some(root))
    assert(DeviceInfo.getVisibleMount("/mnt/disk1/data", Seq.empty) === None)
    // A mount whose parent is not listed, e.g. outside a container root, is a tree root.
    assert(DeviceInfo.getVisibleMount("/mnt/disk1/data", Seq(disk1)) === Some(disk1))
    assert(DeviceInfo.getVisibleMount("/mnt/disk2", Seq(disk1)) === None)
  }

  test("mountinfo decodes mount points with the filesystem charset") {
    // The kernel writes raw path bytes; /mnt/café in ISO-8859-1 is 0xE9, which is
    // not valid UTF-8. Decoding with UTF-8 would produce a replacement character
    // and the mount would never match the working directory's canonical path.
    val mountInfoPath = Files.createTempFile("mountinfo", null)
    try {
      val bytes = "22 1 252:1 / / rw,relatime - ext4 /dev/vda1 rw\n".getBytes(
        StandardCharsets.ISO_8859_1) ++
        "30 22 253:0 / /mnt/caf".getBytes(StandardCharsets.ISO_8859_1) ++
        Array[Byte](0xE9.toByte) ++
        " rw,relatime - xfs /dev/mapper/vg0-lv0 rw\n".getBytes(StandardCharsets.ISO_8859_1)
      Files.write(mountInfoPath, bytes)
      val mounts =
        DeviceInfo.readMountInfos(mountInfoPath, StandardCharsets.ISO_8859_1)
      val cafe = mounts.find(_.mountPoint == "/mnt/café")
      assert(cafe.isDefined, s"/mnt/café not in $mounts")
      assert(DeviceInfo.getVisibleMount("/mnt/café/shuffle", mounts) === cafe)
    } finally {
      Files.delete(mountInfoPath)
    }
  }
}
