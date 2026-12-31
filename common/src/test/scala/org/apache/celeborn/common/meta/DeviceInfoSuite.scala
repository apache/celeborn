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

import java.io.ByteArrayOutputStream
import java.nio.charset.{Charset, StandardCharsets}
import java.nio.file.Files
import java.util

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.meta.DeviceInfo.MountInfo

class DeviceInfoSuite extends CelebornFunSuite {

  private val UTF_8 = StandardCharsets.UTF_8

  private def parse(
      line: String,
      charset: Charset = UTF_8): Option[MountInfo] = {
    readMounts(line.getBytes(charset), charset).headOption
  }

  private def readMounts(
      content: Array[Byte],
      charset: Charset): Seq[MountInfo] = {
    val path = Files.createTempFile("mountinfo", null)
    try {
      Files.write(path, content)
      DeviceInfo.readMountInfos(path, charset)
    } finally {
      Files.delete(path)
    }
  }

  private def readMounts(content: String, charset: Charset = UTF_8): Seq[MountInfo] = {
    readMounts(content.getBytes(charset), charset)
  }

  // The kernel escapes space, tab, line feed and backslash as \ooo octal, and
  // '#' in the source field.
  private def kernelEscape(bytes: Array[Byte], escapeHash: Boolean = false): Array[Byte] = {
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

  private def mountBytes(
      mountPoint: String,
      source: String,
      charset: Charset,
      id: Int = 30,
      parentId: Int = 22,
      majorMinor: String = "253:0"): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    out.write(s"$id $parentId $majorMinor / ".getBytes(StandardCharsets.US_ASCII))
    out.write(kernelEscape(mountPoint.getBytes(charset)))
    out.write(" rw,relatime - xfs ".getBytes(StandardCharsets.US_ASCII))
    out.write(kernelEscape(source.getBytes(charset), escapeHash = true))
    out.write(" rw\n".getBytes(StandardCharsets.US_ASCII))
    out.toByteArray
  }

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
    assert(parse(
      "36 35 253:0 / /mnt/disk1 rw,noatime shared:1 master:2 - xfs /dev/mapper/vg0-lv0 rw") ===
      Some(MountInfo(36, 35, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")))
    assert(parse(
      "36 35 8:1 / /mnt/a\\040b\\011c\\012d\\134e rw - ext4 /dev/my\\040disk rw") ===
      Some(MountInfo(36, 35, "8:1", "/mnt/a b\tc\nd\\e", "/dev/my disk")))
    assert(parse("36 35 0:52 / /proc rw - proc proc rw").map(_.source) ===
      Some("proc"))
    assert(parse("").isEmpty)
    assert(parse("36 35 253:0 / /mnt/disk1 rw shared:1 xfs").isEmpty)
    assert(parse("x 35 253:0 / /mnt/disk1 rw - xfs /dev/vdb rw").isEmpty)
  }

  test("parseMountInfo optional field kinds and zero optional fields") {
    assert(parse(
      "36 35 253:0 / /mnt/disk1 rw shared:1 master:2 propagate_from:3 unbindable " +
        "- xfs /dev/vdb rw") ===
      Some(MountInfo(36, 35, "253:0", "/mnt/disk1", "/dev/vdb")))
    assert(parse("36 35 253:0 / /mnt/disk1 rw - xfs /dev/vdb rw") ===
      Some(MountInfo(36, 35, "253:0", "/mnt/disk1", "/dev/vdb")))
  }

  test("parseMountInfo root field '-' is not the separator") {
    assert(parse("36 35 253:0 - /mnt/disk1 rw shared:1 - xfs /dev/vdb rw") ===
      Some(MountInfo(36, 35, "253:0", "/mnt/disk1", "/dev/vdb")))
  }

  test("parseMountInfo truncated and malformed lines") {
    assert(parse("36 35 253:0 / /mnt/disk1 rw shared:1 - xfs").isEmpty)
    assert(parse("36 35 253:0 / /mnt/disk1 rw shared:1 -").isEmpty)
    assert(parse("36 35 253:0 / /mnt/disk1 rw - xfs /dev/vdb rw extra tolerated") ===
      Some(MountInfo(36, 35, "253:0", "/mnt/disk1", "/dev/vdb")))
    // a raw space inside the super options shifts the last fields, like CIFS mounts
    assert(parse("36 35 253:0 / /mnt/disk1 rw - cifs //server/share rw unc=\\\\server\\share") ===
      Some(MountInfo(36, 35, "253:0", "/mnt/disk1", "//server/share")))
  }

  test("parseMountInfo rejects empty and relative mount points") {
    // consecutive spaces leave the mount point field empty
    assert(parse("36 35 253:0 /  /mnt/disk1 rw - xfs /dev/vdb rw").isEmpty)
    assert(parse("36 35 253:0 /  rw,relatime shared:1 - xfs /dev/vdb rw").isEmpty)
    assert(parse("36 35 253:0 / mnt/disk1 rw - xfs /dev/vdb rw").isEmpty)
    assert(parse("36 35 253:0 / \\040/mnt/disk1 rw - xfs /dev/vdb rw").isEmpty)
    assert(parse("36 35 253:0 / / rw - xfs /dev/vdb rw").map(_.mountPoint) === Some("/"))
  }

  test("parseMountInfo escapes and invalid escapes") {
    assert(parse("36 35 8:1 / /mnt/a\\040b\\011c\\012d\\134e rw - ext4 /dev/my\\040disk rw") ===
      Some(MountInfo(36, 35, "8:1", "/mnt/a b\tc\nd\\e", "/dev/my disk")))
    // '#' is escaped in the source field
    assert(parse("36 35 0:52 / /mnt rw - nfs 10.0.0.1:/data\\043snap rw").map(_.source) ===
      Some("10.0.0.1:/data#snap"))
    // \134040 restores to a literal backslash plus "040", decoded in a single pass
    assert(parse("36 35 8:1 / /mnt/a\\134040b rw - ext4 /dev/vdb rw").map(_.mountPoint) ===
      Some("/mnt/a\\040b"))
    // invalid escapes stay literal
    assert(parse("36 35 8:1 / /mnt/a\\999b rw - ext4 /dev/vdb rw").map(_.mountPoint) ===
      Some("/mnt/a\\999b"))
    assert(parse("36 35 8:1 / /mnt/a\\0b rw - ext4 /dev/vdb rw").map(_.mountPoint) ===
      Some("/mnt/a\\0b"))
    assert(parse("36 35 8:1 / /mnt/a\\yb rw - ext4 /dev/vdb rw").map(_.mountPoint) ===
      Some("/mnt/a\\yb"))
    assert(parse("36 35 8:1 / /mnt/a\\ rw - ext4 /dev/vdb rw").map(_.mountPoint) ===
      Some("/mnt/a\\"))
  }

  test("mountinfo unescapes octal escapes before decoding multibyte paths") {
    // Shift_JIS 表 is 0x95 0x5C; the kernel writes the 0x5C byte as \134, so the
    // raw field is 0x95 "\134". Decoding before unescaping yields "/mnt/表134".
    val shiftJis = Charset.forName("Shift_JIS")
    val big5 = Charset.forName("Big5")
    Seq(
      ("/mnt/表", shiftJis),
      ("/mnt/ソ", shiftJis),
      ("/mnt/許", big5)).foreach { case (mountPoint, charset) =>
      val mounts = readMounts(
        "22 1 252:1 / / rw - ext4 /dev/vda1 rw\n".getBytes(StandardCharsets.US_ASCII) ++
          mountBytes(mountPoint, "/dev/mapper/vg0-lv0", charset),
        charset)
      assert(
        mounts.exists(_.mountPoint == mountPoint),
        s"$mountPoint decoded as ${mounts.map(_.mountPoint)}")
    }
  }

  test("mountinfo decodes mount points with the filesystem charset") {
    // The kernel writes raw path bytes; /mnt/café in ISO-8859-1 is 0xE9, which is
    // not valid UTF-8. Decoding with UTF-8 would produce a replacement character
    // and the mount would never match the working directory's canonical path.
    val bytes = "22 1 252:1 / / rw,relatime - ext4 /dev/vda1 rw\n".getBytes(
      StandardCharsets.ISO_8859_1) ++
      "30 22 253:0 / /mnt/caf".getBytes(StandardCharsets.ISO_8859_1) ++
      Array[Byte](0xE9.toByte) ++
      " rw,relatime - xfs /dev/mapper/vg0-lv0 rw\n".getBytes(StandardCharsets.ISO_8859_1)
    val mounts = readMounts(bytes, StandardCharsets.ISO_8859_1)
    val cafe = mounts.find(_.mountPoint == "/mnt/café")
    assert(cafe.isDefined, s"/mnt/café not in $mounts")
    assert(DeviceInfo.getVisibleMount("/mnt/café/shuffle", mounts) === cafe)

    val utf8 = readMounts(
      mountBytes("/mnt/日本語 dir", "/dev/mapper/vg0-lv0", UTF_8),
      UTF_8)
    assert(utf8.exists(_.mountPoint == "/mnt/日本語 dir"))
  }

  test("mountinfo round-trips kernel-escaped paths") {
    val paths = Seq(
      "/mnt/a b",
      "/mnt/a\tb",
      "/mnt/a\nb",
      "/mnt/a\\b",
      "/mnt/a%b",
      "/mnt/a\"b",
      "/mnt/a-b",
      "/mnt/#src")
    Seq(
      UTF_8,
      StandardCharsets.ISO_8859_1,
      Charset.forName("Shift_JIS"),
      Charset.forName("Big5")).foreach { charset =>
      paths.filter(p => charset.newEncoder().canEncode(p)).foreach { path =>
        val mounts = readMounts(mountBytes(path, "10.0.0.1:/data#s", charset), charset)
        assert(
          mounts.exists(m => m.mountPoint == path && m.source == "10.0.0.1:/data#s"),
          s"$path in $charset round-tripped as ${mounts.map(m => (m.mountPoint, m.source))}")
      }
    }
  }

  test("readMountInfos file shapes") {
    assert(readMounts("36 35 253:0 / /mnt/disk1 rw - xfs /dev/vdb rw").length === 1)
    assert(readMounts("36 35 253:0 / /mnt/disk1 rw - xfs /dev/vdb rw\n\n").length === 1)
    assert(readMounts("").isEmpty)
    val two = readMounts(
      "36 35 253:0 / /mnt/disk1 rw - xfs /dev/vdb rw\n" +
        "malformed line\n" +
        "37 35 253:1 / /mnt/disk2 rw - xfs /dev/vdc rw\n")
    assert(two.map(_.mountPoint).toSet === Set("/mnt/disk1", "/mnt/disk2"))
  }

  test("getVisibleMount stops on duplicate mount ids") {
    val mounts = Seq(
      MountInfo(22, 1, "252:1", "/", "/dev/vda1"),
      MountInfo(30, 22, "253:0", "/mnt/disk1", "/dev/dm-0"),
      MountInfo(22, 30, "253:1", "/mnt/disk1", "/dev/dm-1"))
    Seq(mounts, mounts.reverse).foreach { table =>
      assert(DeviceInfo.getVisibleMount("/mnt/disk1/data", table) === None)
      assert(DeviceInfo.getVisibleMount("/mnt/disk2/data", table).map(_.majorMinor) ===
        Some("252:1"))
    }
  }

  test("test getVisibleMount") {
    val root = MountInfo(22, 1, "252:1", "/", "/dev/vda1")
    val disk1 = MountInfo(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")
    val disk10 = MountInfo(31, 22, "253:1", "/mnt/disk10", "/dev/mapper/vg1-lv1")
    val mounts = Seq(root, disk1, disk10)

    assert(DeviceInfo.getVisibleMount("/mnt/disk1", mounts) === Some(disk1))
    assert(DeviceInfo.getVisibleMount("/mnt/disk1/data", mounts) === Some(disk1))
    assert(DeviceInfo.getVisibleMount("/mnt/disk10/data", mounts) === Some(disk10))
    assert(DeviceInfo.getVisibleMount("/mnt/disk2/data", mounts) === Some(root))
    assert(DeviceInfo.getVisibleMount("/mnt/disk1/data", Seq.empty) === None)
    // A mount whose parent is not listed, e.g. outside a container root, is a tree root.
    assert(DeviceInfo.getVisibleMount("/mnt/disk1/data", Seq(disk1)) === Some(disk1))
    assert(DeviceInfo.getVisibleMount("/mnt/disk2", Seq(disk1)) === None)
    assert(DeviceInfo.getVisibleMount("/", mounts) === Some(root))
  }

  test("getVisibleMount picks the topmost of mounts stacked three deep") {
    val mounts = Seq(
      MountInfo(22, 1, "252:1", "/", "/dev/vda1"),
      MountInfo(30, 22, "253:0", "/mnt/disk1", "/dev/sdb"),
      MountInfo(40, 30, "253:1", "/mnt/disk1", "/dev/sdc"),
      MountInfo(50, 40, "253:2", "/mnt/disk1", "/dev/sdd"))
    val top = mounts.last
    Seq(mounts, mounts.reverse, new scala.util.Random(7).shuffle(mounts)).foreach { order =>
      assert(DeviceInfo.getVisibleMount("/mnt/disk1/data", order) === Some(top))
    }
  }

  test("getVisibleMount nested inner and outer mounts") {
    val mounts = Seq(
      MountInfo(22, 1, "252:1", "/", "/dev/vda1"),
      MountInfo(30, 22, "253:0", "/mnt", "/dev/sdb"),
      MountInfo(31, 30, "253:1", "/mnt/inner", "/dev/sdc"))
    assert(DeviceInfo.getVisibleMount("/mnt/inner/x", mounts) === Some(mounts(2)))
    assert(DeviceInfo.getVisibleMount("/mnt/other", mounts) === Some(mounts(1)))
  }

  test("getVisibleMount two covering roots: highest mount id wins under all orders") {
    val mounts = Seq(
      MountInfo(22, 22, "252:1", "/", "/dev/vda1"),
      MountInfo(45, 45, "253:0", "/", "/dev/mapper/vg0-lv0"))
    val orders = Seq(mounts, mounts.reverse) ++
      Seq(11, 22, 33).map(seed => new scala.util.Random(seed).shuffle(mounts))
    orders.foreach { order =>
      assert(DeviceInfo.getVisibleMount("/data", order) === Some(mounts(1)))
    }
  }
}
