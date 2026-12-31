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

package org.apache.celeborn.common.util

import java.io.Closeable
import java.util
import java.util.Collections
import java.util.concurrent.atomic.AtomicInteger

import org.roaringbitmap.RoaringBitmap
import org.scalatest.matchers.must.Matchers.contain
import org.scalatest.matchers.should.Matchers.convertToAnyShouldWrapper

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.client.{MasterEndpointResolver, StaticMasterEndpointResolver}
import org.apache.celeborn.common.exception.CelebornException
import org.apache.celeborn.common.identity.{DefaultIdentityProvider, UserIdentifier}
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.metrics.{ClientMetric, MetricType}
import org.apache.celeborn.common.network.protocol.SerdeVersion
import org.apache.celeborn.common.protocol.{PartitionLocation, PbRegisterApplicationRequest, PbRequestWorkers, PbRequestWorkersResponse, PbReviseLostShuffles, PbReviseLostShufflesResponse, StorageInfo, TransportModuleConstants}
import org.apache.celeborn.common.protocol.message.ControlMessages.{CommitFilesResponse, GetReducerFileGroupResponse, HeartbeatFromApplication, MapperEnd, MapperMetrics, ReviseLostShuffles, ReviseLostShufflesResponse}
import org.apache.celeborn.common.protocol.message.StatusCode

class UtilsSuite extends CelebornFunSuite {

  test("RPC application identifiers are checked even when authentication is disabled") {
    val endpoint = new org.apache.celeborn.common.rpc.RpcEndpoint {
      override val rpcEnv: org.apache.celeborn.common.rpc.RpcEnv = null
    }
    val client =
      org.mockito.Mockito.mock(classOf[org.apache.celeborn.common.network.client.TransportClient])
    org.mockito.Mockito.when(client.getClientId).thenReturn(null)
    val context = new org.apache.celeborn.common.rpc.netty.RemoteNettyRpcCallContext(
      org.mockito.Mockito.mock(classOf[org.apache.celeborn.common.rpc.netty.NettyRpcEnv]),
      org.mockito.Mockito.mock(
        classOf[org.apache.celeborn.common.network.client.RpcResponseCallback]),
      org.apache.celeborn.common.rpc.RpcAddress("localhost", 1234),
      client)
    endpoint.checkAuth(context, "application_123_0001")
    Seq("", "..", "../outside", "file:outside").foreach { appId =>
      intercept[IllegalArgumentException] {
        endpoint.checkAuth(context, appId)
      }
    }
  }

  test("application identifiers must be single directory names") {
    Seq("application_123_0001", "app-1", "app.v2", "app..v2", "作业-1").foreach {
      Utils.validateApplicationId
    }
    Seq(
      null,
      "",
      ".",
      "..",
      "../outside",
      "/absolute",
      "app/child",
      "app\\child",
      "file:outside",
      "app\u0000id",
      "app\nid",
      "app\n",
      "app\r\n").foreach { appId =>
      intercept[IllegalArgumentException] {
        Utils.validateApplicationId(appId)
      }
    }
  }

  test("application identifiers retain their Unicode characters in registration messages") {
    val pair = Character.toChars(0x1F642)
    val id = "app-" + new String(pair)
    Utils.validateApplicationId(id)
    val request = PbRegisterApplicationRequest.newBuilder().setId(id).build()
    assert(PbRegisterApplicationRequest.parseFrom(request.toByteArray).getId == id)

    Seq("app-" + pair(0), "app-" + pair(1), "a" + pair(0) + "b").foreach { malformed =>
      intercept[IllegalArgumentException](Utils.validateApplicationId(malformed))
    }
  }

  test("stringToSeq") {
    val seq1 = Seq("asd", "bcd", "def")
    assert(seq1 == Utils.stringToSeq("asd,bcd,def"))

    val seq2 = Seq("a", "b", "d")
    assert(seq2 == Utils.stringToSeq("a,,b,d,"))
  }

  test("byteStringAsKB") {
    assert(1 == Utils.byteStringAsKb("1KB"))
    assert(1024 == Utils.byteStringAsKb("1MB"))
  }

  test("byteStringAsMb") {
    assert(16 == Utils.byteStringAsMb("16384KB"))
    assert(1 == Utils.byteStringAsMb("1MB"))
  }

  test("byteStringAsGb") {
    assert(16 == Utils.byteStringAsGb("16384MB"))
    assert(1 == Utils.byteStringAsGb("1GB"))
  }

  test("memoryStringToMb") {
    assert(16 == Utils.memoryStringToMb("16MB"))
    assert(16384 == Utils.memoryStringToMb("16GB"))
  }

  test("bytesToString") {
    assert("16.0 KiB" == Utils.bytesToString(16384))
    assert("16.0 MiB" == Utils.bytesToString(16777216))
    assert("16.0 GiB" == Utils.bytesToString(17179869184L))
  }

  test("msDurationToString") {
    assert(Utils.msDurationToString(1) === "1 ms")
    assert(Utils.msDurationToString(1234) === "1.2 s")
    assert(Utils.msDurationToString(67890) === "1.1 m")
    assert(Utils.msDurationToString(3678000) === "1.02 h")
  }

  test("nanoDurationToString") {
    assert(Utils.nanoDurationToString(1) === "1 ns")
    assert(Utils.nanoDurationToString(123456) === "123456 ns")
    assert(Utils.nanoDurationToString(1234567) === "1.2 ms")
    assert(Utils.nanoDurationToString(123456789L) === "123.5 ms")
    assert(Utils.nanoDurationToString(1234567890L) === "1.2 s")
    assert(Utils.nanoDurationToString(1234567890123L) === "20.6 m")
    assert(Utils.nanoDurationToString(12345678901234L) === "3.43 h")
  }

  test("extractHostPortFromCelebornUrl") {
    val target = ("abc", 123)
    val result = Utils.extractHostPortFromCelebornUrl("celeborn://abc:123")
    assert(target.equals(result))
  }

  test("tryOrExit") {
    Utils.tryOrExit({
      val a = 1
      val b = 3
      a + b
    })
  }

  test("encodeFileNameToURIRawPath") {
    assert("abc%3F" == Utils.encodeFileNameToURIRawPath("abc?"))
    assert("abc%3E" == Utils.encodeFileNameToURIRawPath("abc>"))
  }

  test("classIsLoadable") {
    assert(Utils.classIsLoadable("java.lang.String"))
    assert(false == Utils.classIsLoadable("a.b.c.d.e.f"))
  }

  test("instantiateMasterEndpointResolver") {
    val celebornConf = new CelebornConf()
    val masterEndpointResolver = Utils.instantiateMasterEndpointResolver[MasterEndpointResolver](
      celebornConf.masterEndpointResolver,
      celebornConf,
      isWorker = true)

    assert(masterEndpointResolver.isInstanceOf[MasterEndpointResolver])
    assert(masterEndpointResolver.isInstanceOf[StaticMasterEndpointResolver])
  }

  test("instantiateMasterEndpointResolver invalid resolver classname") {
    val celebornConf = new CelebornConf()
    val invalidClassName = "invalidClassName"

    val e = intercept[CelebornException] {
      Utils.instantiateMasterEndpointResolver[MasterEndpointResolver](
        invalidClassName,
        celebornConf,
        isWorker = true)
    }
    assert(s"Failed to instantiate masterEndpointResolver $invalidClassName." === e.getMessage)
  }

  test("splitPartitionLocationUniqueId") {
    assert((1, 1).equals(Utils.splitPartitionLocationUniqueId("1-1")))
  }

  test("splitShuffleKey") {
    // plain appId without '-'
    assert(("app0", 1).equals(Utils.splitShuffleKey("app0-1")))
    // applicationId containing '-' (e.g. Spark application_<timestamp>_<id>)
    assert(("application_1690000000000_0001", 7)
      .equals(Utils.splitShuffleKey("application_1690000000000_0001-7")))
    // round-trip with makeShuffleKey
    val key = Utils.makeShuffleKey("application_1690000000000_0001", 42)
    assert(("application_1690000000000_0001", 42).equals(Utils.splitShuffleKey(key)))
  }

  test("splitPartitionLocationUniqueId multiple segments") {
    // partitionId is an Int and never contains '-'; only the trailing epoch is sliced off.
    assert((123, 5).equals(Utils.splitPartitionLocationUniqueId("123-5")))
  }

  test("splitAttemptKey") {
    assert((0, 0).equals(Utils.splitAttemptKey("0-0")))
    assert((12, 34).equals(Utils.splitAttemptKey("12-34")))
  }

  test("bytesToInt") {
    assert(1229202015 == Utils.bytesToInt(Array(73.toByte, 68.toByte, 34.toByte, 95.toByte)))

    assert(1596081225 == Utils.bytesToInt(Array(73.toByte, 68.toByte, 34.toByte, 95.toByte), false))
  }

  test("getThreadDump") {
    assert(Utils.getThreadDump().nonEmpty)
  }

  test("MapperEnd class convert with pb") {
    val mapperEnd =
      MapperEnd(
        1,
        1,
        1,
        2,
        1,
        Collections.emptyMap(),
        1,
        Array.emptyIntArray,
        Array.emptyLongArray,
        SerdeVersion.V1,
        MapperMetrics(123456L, 789L))
    val mapperEndTrans =
      Utils.fromTransportMessage(Utils.toTransportMessage(mapperEnd)).asInstanceOf[MapperEnd]
    assert(mapperEnd.shuffleId == mapperEndTrans.shuffleId)
    assert(mapperEnd.mapId == mapperEndTrans.mapId)
    assert(mapperEnd.attemptId == mapperEndTrans.attemptId)
    assert(mapperEnd.numMappers == mapperEndTrans.numMappers)
    assert(mapperEnd.partitionId == mapperEndTrans.partitionId)
    assert(mapperEnd.failedBatchSet == mapperEndTrans.failedBatchSet)
    assert(mapperEnd.numPartitions == mapperEndTrans.numPartitions)
    assert(mapperEnd.metrics == mapperEndTrans.metrics)
    mapperEnd.crc32PerPartition.array should contain theSameElementsInOrderAs mapperEndTrans.crc32PerPartition
    mapperEnd.bytesWrittenPerPartition.array should contain theSameElementsInOrderAs mapperEndTrans.bytesWrittenPerPartition
  }

  test("PbRequestWorkers messages convert with TransportMessage") {
    val excludedWorker = new WorkerInfo("host1", 1001, 1002, 1003, 1004)
    val request = PbRequestWorkers.newBuilder()
      .setApplicationId("app-1")
      .setUserIdentifier(
        PbSerDeUtils.toPbUserIdentifier(new UserIdentifier("tenant", "user")))
      .setMaxWorkers(10)
      .setTagsExpr("tag-a,tag-b")
      .setShouldReplicate(true)
      .setAvailableStorageTypes(StorageInfo.LOCAL_DISK_MASK)
      .addExcludedWorkerSet(PbSerDeUtils.toPbWorkerInfo(excludedWorker, true, true))
      .build()
    val convertedRequest =
      Utils.fromTransportMessage(Utils.toTransportMessage(request)).asInstanceOf[PbRequestWorkers]
    assert(convertedRequest == request)

    val response = PbRequestWorkersResponse.newBuilder()
      .setStatus(StatusCode.SUCCESS.getValue)
      .addWorkers(PbSerDeUtils.toPbWorkerInfo(excludedWorker, true, true).toBuilder
        .setNetworkLocation("/rack-1")
        .build())
      .build()
    val convertedResponse =
      Utils.fromTransportMessage(Utils.toTransportMessage(response))
        .asInstanceOf[PbRequestWorkersResponse]
    assert(convertedResponse == response)
  }

  test("ReviseLostShuffles class convert with pb") {
    val req = ReviseLostShuffles("app-1", util.Arrays.asList[Integer](1, 2, 3), "req-1")
    val reqTrans = Utils.fromTransportMessage(Utils.toTransportMessage(req))
      .asInstanceOf[PbReviseLostShuffles]
    assert(req.getAppId == reqTrans.getAppId)
    assert(req.getLostShufflesList == reqTrans.getLostShufflesList)
    assert(req.getRequestId == reqTrans.getRequestId)

    val resp = ReviseLostShufflesResponse(true, "ok")
    val respTrans = Utils.fromTransportMessage(Utils.toTransportMessage(resp))
      .asInstanceOf[PbReviseLostShufflesResponse]
    assert(resp.getSuccess == respTrans.getSuccess)
    assert(resp.getMessage == respTrans.getMessage)
  }

  test("route a Curvine URI through the HDFS tier and forward Hadoop settings") {
    val dir = "cv://analytics/celeborn"
    val conf = new CelebornConf(false)
      .set("celeborn.storage.availableTypes", "HDFS")
      .set("celeborn.storage.hdfs.dir", dir)
      .set("celeborn.hadoop.fs.cv.impl", "io.curvine.CurvineFileSystem")
      .set("celeborn.hadoop.fs.cv.analytics.master_addrs", "curvine-master:8995")

    assert(conf.remoteStorageDirs == Some(Set(StorageInfo.Type.HDFS -> dir)))
    val uri = java.net.URI.create(conf.hdfsDir)
    val prefix = s"fs.${uri.getScheme}"
    val hadoopConf = CelebornHadoopUtils.newConfiguration(conf)
    assert(hadoopConf.get(s"$prefix.impl") == "io.curvine.CurvineFileSystem")
    assert(hadoopConf.get(s"$prefix.${uri.getAuthority}.master_addrs") == "curvine-master:8995")
  }

  test("validate HDFS compatible fs path") {
    val hdfsPath = "hdfs://xxx:9000/xxxx/xx-xx/x-x-x"
    val simpleHdfsPath = "hdfs:///xxxx/xx-xx/x-x-x"
    val sortedHdfsPath = "hdfs://xxx:9000/xxxx/xx-xx/x-x-x.sorted"
    val indexHdfsPath = "hdfs://xxx:9000/xxxx/xx-xx/x-x-x.index"
    assert(true == Utils.isHdfsPath(hdfsPath))
    assert(true == Utils.isHdfsPath(sortedHdfsPath))
    assert(true == Utils.isHdfsPath(indexHdfsPath))
    assert(true == Utils.isHdfsPath(simpleHdfsPath))

    val juicePath = "jfs://xxxx/xx-xx/x-x-x"
    val sortedJuicePath = "jfs://xxxx/xx-xx/x-x-x.sorted"
    val indexJuicePath = "jfs://xxxx/xx-xx/x-x-x.index"
    assert(true == Utils.isHdfsPath(juicePath))
    assert(true == Utils.isHdfsPath(sortedJuicePath))
    assert(true == Utils.isHdfsPath(indexJuicePath))

    val abfssPath = "abfss://container@account.dfs.core.windows.net/celeborn/xx-xx/x-x-x"
    val sortedAbfssPath = abfssPath + ".sorted"
    val indexAbfssPath = abfssPath + ".index"
    val abfsPath = "abfs://container@account.dfs.core.windows.net/celeborn/x-x-x"
    assert(true == Utils.isHdfsPath(abfssPath))
    assert(true == Utils.isHdfsPath(sortedAbfssPath))
    assert(true == Utils.isHdfsPath(indexAbfssPath))
    assert(true == Utils.isHdfsPath(abfsPath))
    assert(false == Utils.isS3Path(abfssPath))
    assert(false == Utils.isOssPath(abfssPath))

    val ossPath = "oss://xxxx/xx-xx/x-x-x"
    val sortedOssPath = "oss://xxxx/xx-xx/x-x-x.sorted"
    val indexOssPath = "oss://xxxx/xx-xx/x-x-x.index"
    assert(false == Utils.isHdfsPath(ossPath))
    assert(false == Utils.isHdfsPath(sortedOssPath))
    assert(false == Utils.isHdfsPath(indexOssPath))

    val localPath = "/xxx/xxx/xx-xx/x-x-x"
    assert(false == Utils.isHdfsPath(localPath))
  }

  test("validate s3 compatible fs path") {
    val hdfsPath = "hdfs://xxx:9000/xxxx/xx-xx/x-x-x"
    val simpleS3Path = "s3a://xxxx/xx-xx/x-x-x"
    val sortedS3Path = "s3a://xxx/xxxx/xx-xx/x-x-x.sorted"
    val indexS3Path = "s3a://xxx/xxxx/xx-xx/x-x-x.index"
    assert(false == Utils.isS3Path(hdfsPath))
    assert(false == Utils.isHdfsPath(simpleS3Path))
    assert(true == Utils.isS3Path(simpleS3Path))
    assert(true == Utils.isS3Path(sortedS3Path))
    assert(true == Utils.isS3Path(indexS3Path))
  }

  test("validate oss compatible fs path") {
    val hdfsPath = "hdfs://xxx:9000/xxxx/xx-xx/x-x-x"
    val simpleOssPath = "oss://xxxx/xx-xx/x-x-x"
    val sortedOssPath = "oss://xxx/xxxx/xx-xx/x-x-x.sorted"
    val indexOssPath = "oss://xxx/xxxx/xx-xx/x-x-x.index"
    assert(false == Utils.isOssPath(hdfsPath))
    assert(false == Utils.isHdfsPath(simpleOssPath))
    assert(true == Utils.isOssPath(simpleOssPath))
    assert(true == Utils.isOssPath(sortedOssPath))
    assert(true == Utils.isOssPath(indexOssPath))
  }

  test("GetReducerFileGroupResponse class convert with pb") {
    val fileGroup = new util.HashMap[Integer, util.Set[PartitionLocation]]
    fileGroup.put(0, partitionLocation(0))
    fileGroup.put(1, partitionLocation(1))
    fileGroup.put(2, partitionLocation(2))

    val attempts = Array(0, 0, 1)
    val response = GetReducerFileGroupResponse(StatusCode.STAGE_ENDED, fileGroup, attempts)
    val responseTrans = Utils.fromTransportMessage(Utils.toTransportMessage(response)).asInstanceOf[
      GetReducerFileGroupResponse]

    assert(response.status == responseTrans.status)
    assert(util.Arrays.equals(response.attempts, responseTrans.attempts))
    val set =
      (response.fileGroup.values().toArray diff responseTrans.fileGroup.values().toArray).toSet
    assert(set.size == 0)
  }

  test("CommitFilesResponse with empty map-id bitmap survives transport round-trip") {
    // An empty RoaringBitmap serializes to ByteString.EMPTY and deserializes back to null,
    // which used to NPE when merged into the ConcurrentHashMap in CommitHandler.processResponse.
    val committedMapIdBitMap = new util.HashMap[String, RoaringBitmap]()
    committedMapIdBitMap.put("0-0", new RoaringBitmap())
    val nonEmpty = RoaringBitmap.bitmapOf(1, 2, 3)
    committedMapIdBitMap.put("0-1", nonEmpty)

    val response = CommitFilesResponse(
      StatusCode.SUCCESS,
      Collections.emptyList[String](),
      Collections.emptyList[String](),
      Collections.emptyList[String](),
      Collections.emptyList[String](),
      committedMapIdBitMap = committedMapIdBitMap)
    val responseTrans = Utils.fromTransportMessage(Utils.toTransportMessage(response))
      .asInstanceOf[CommitFilesResponse]

    assert(!responseTrans.committedMapIdBitMap.containsValue(null))
    assert(!responseTrans.committedMapIdBitMap.containsKey("0-0"))
    assert(responseTrans.committedMapIdBitMap.get("0-1") == nonEmpty)

    val concurrent = JavaUtils.newConcurrentHashMap[String, RoaringBitmap]()
    concurrent.putAll(responseTrans.committedMapIdBitMap)
    assert(concurrent.size() == 1)
  }

  test("HeartbeatFromApplication carries client metrics through pb serde") {
    val clientMetrics = new util.HashMap[String, ClientMetric]()
    clientMetrics.put("ClientExcludedWorkerCount", ClientMetric(2L, MetricType.Gauge))
    clientMetrics.put("ClientReviveCount", ClientMetric(17L, MetricType.Counter))

    val metricLabels = new util.HashMap[String, String]()
    metricLabels.put("env", "prod")
    metricLabels.put("team", "data-eng")

    val heartbeat = HeartbeatFromApplication(
      "app-1",
      100L,
      10L,
      3L,
      1L,
      new util.HashMap[String, java.lang.Long](),
      new util.HashMap[String, java.lang.Long](),
      new util.ArrayList(),
      shouldResponse = true,
      clientMetrics = clientMetrics,
      metricLabels = metricLabels)

    val heartbeatTrans = Utils.fromTransportMessage(Utils.toTransportMessage(heartbeat))
      .asInstanceOf[HeartbeatFromApplication]

    assert(heartbeatTrans.clientMetrics == clientMetrics)
    assert(heartbeatTrans.metricLabels == metricLabels)
  }

  test("validate number of client/server netty threads") {
    val celebornConf = new CelebornConf()
    celebornConf.set("celeborn.io.maxDefaultNettyThreads", "100")
    val transportConf =
      Utils.fromCelebornConf(celebornConf, TransportModuleConstants.PUSH_MODULE, 120)
    assert(transportConf.serverThreads() == 100)
    assert(transportConf.clientThreads() == 100)
  }

  test("parse colon separated host ports") {
    val ipV4Host = "192.168.0.1"
    val ipV6Host = "2600:1f13:9f:2d00:4a70:cc69:737d:7cb0"
    assert(Utils.parseColonSeparatedHostPorts(s"$ipV4Host:1000", 1).sameElements(
      Array[Object](ipV4Host, "1000")))
    assert(Utils.parseColonSeparatedHostPorts(s"$ipV4Host:1:2:3:4", 4).sameElements(
      Array[Object](ipV4Host, "1", "2", "3", "4")))
    assert(Utils.parseColonSeparatedHostPorts(s"$ipV6Host:1000", 1).sameElements(
      Array[Object](ipV6Host, "1000")))
    assert(Utils.parseColonSeparatedHostPorts(s"$ipV6Host:1:2:3:4", 4).sameElements(
      Array[Object](ipV6Host, "1", "2", "3", "4")))
  }

  def partitionLocation(partitionId: Int): util.HashSet[PartitionLocation] = {
    val partitionSet = new util.HashSet[PartitionLocation]
    for (i <- 0 until 3) {
      partitionSet.add(new PartitionLocation(
        partitionId,
        i,
        "host",
        100,
        1000,
        1001,
        100,
        PartitionLocation.Mode.PRIMARY))
    }
    partitionSet
  }

  test("test instantiate") {
    val celebornConf = new CelebornConf()
    val testInstance = Utils.instantiateClassWithCelebornConf[DefaultIdentityProvider](
      celebornConf.identityProviderClass,
      celebornConf)
    assert(testInstance.isInstanceOf[DefaultIdentityProvider])
  }

  test("tryWithResources should evaluate the resource expression once and close the resource given to the function") {
    val evaluations = new AtomicInteger(0)

    class Resource extends Closeable {
      var closed: Boolean = false
      override def close(): Unit = closed = true
    }

    val received = Utils.tryWithResources {
      evaluations.incrementAndGet()
      new Resource
    }(res => res)

    assert(evaluations.get() == 1)
    assert(received.closed)

    var thrownReceived: Resource = null
    intercept[RuntimeException] {
      Utils.tryWithResources {
        evaluations.incrementAndGet()
        new Resource
      } { res =>
        thrownReceived = res
        throw new RuntimeException("func failed")
      }
    }
    assert(evaluations.get() == 2)
    assert(thrownReceived.closed)
    assert(thrownReceived ne received)
  }
}
