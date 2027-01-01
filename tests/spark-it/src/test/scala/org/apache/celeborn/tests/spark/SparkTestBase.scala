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

package org.apache.celeborn.tests.spark

import scala.collection.immutable
import scala.util.Random

import org.apache.spark.{SPARK_VERSION, SparkConf}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.internal.SQLConf
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import org.scalatest.funsuite.AnyFunSuite
import org.testcontainers.utility.DockerImageName

import org.apache.celeborn.client.ShuffleClient
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf._
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.protocol.ShuffleMode
import org.apache.celeborn.service.deploy.MiniClusterFeature
import org.apache.celeborn.service.deploy.worker.Worker

trait SparkTestBase extends AnyFunSuite
  with Logging with MiniClusterFeature with BeforeAndAfterAll with BeforeAndAfterEach {

  val Spark3OrNewer = SPARK_VERSION >= "3.0"
  println(s"Spark version is $SPARK_VERSION, Spark3OrNewer: $Spark3OrNewer")

  private val isSpark42 = SPARK_VERSION.startsWith("4.2")
  private val s3TestsRequired = isSpark42 &&
    java.lang.Boolean.getBoolean("celeborn.s3.tests.enabled")

  lazy val isS3LibraryAvailable = isSpark42 &&
    isClassPresent("org.apache.hadoop.fs.s3a.S3AFileSystem", required = s3TestsRequired)

  // The previously pinned official image (minio/minio:RELEASE.2023-09-04T19-57-37Z) was removed
  // from Docker Hub. This substitute serves the same MinIO API and bundles the `mc` client the
  // S3 suites exec in-container to create the test bucket. DockerImageName has no digest support,
  // so the image is pinned by tag.
  val minioImage: DockerImageName =
    DockerImageName.parse("pgsty/minio:RELEASE.2026-08-04T00-00-00Z")
      .asCompatibleSubstituteFor("minio/minio")

  private val sampleSeq: immutable.Seq[(Char, Int)] = (1 to 78)
    .map(Random.alphanumeric)
    .toList
    .map(v => (v.toUpper, Random.nextInt(12) + 1))

  override def beforeAll(): Unit = {
    logInfo("test initialized , setup Celeborn mini cluster")
    // Use 3 workers (the MiniClusterFeature default) rather than 5. The spark-it suites run
    // serially in a single JVM (scalatest forkMode=once), so every extra worker multiplies the
    // long-lived thread/CPU footprint across the whole module. Under CPU contention on CI runners
    // that surplus starves RPC handlers long enough to blow the 240s network timeout, which then
    // amplifies through read retries and Spark stage reattempts into multi-minute hangs. 3 workers
    // still exercises replication and slot spreading while cutting that footprint.
    setupMiniClusterWithRandomPorts(workerNum = 3)
  }

  override def afterAll(): Unit = {
    logInfo("all test complete , stop Celeborn mini cluster")
    // Tear down any SparkSession/SparkContext still alive in this JVM before the next suite runs.
    // Spark integration suites run sequentially (parallelExecution = false), but a context that is
    // not stopped keeps its LifecycleManager and the process-wide static ShuffleClient alive. A
    // straggler task from such a leaked context can then bind to a later suite's LifecycleManager
    // through the shared client and corrupt celebornShuffleId 0 (ArrayIndexOutOfBoundsException or
    // CommitMetadata CRC mismatch). Stopping the context here triggers SparkShuffleManager.stop(),
    // which shuts the client down and stops the LifecycleManager.
    stopActiveSparkSessions()
    shutdownMiniCluster()
  }

  protected def stopActiveSparkSessions(): Unit = {
    SparkSession.getActiveSession.orElse(SparkSession.getDefaultSession).foreach(_.stop())
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    ShuffleClient.reset()
  }

  var workerDirs: Seq[String] = Seq.empty

  def getOneWorker(): Worker = {
    workerInfos.head._1
  }

  override def createWorker(map: Map[String, String]): Worker = {
    val storageDir = createTmpDir()
    this.synchronized {
      workerDirs = workerDirs :+ storageDir
    }
    super.createWorker(map, storageDir)
  }

  def updateSparkConf(sparkConf: SparkConf, mode: ShuffleMode): SparkConf = {
    sparkConf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    sparkConf.set(
      "spark.shuffle.manager",
      "org.apache.spark.shuffle.celeborn.SparkShuffleManager")
    sparkConf.set("spark.shuffle.useOldFetchProtocol", "true")
    sparkConf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
    sparkConf.set("spark.shuffle.service.enabled", "false")
    sparkConf.set("spark.sql.adaptive.skewJoin.enabled", "false")
    sparkConf.set("spark.sql.adaptive.localShuffleReader.enabled", "false")
    sparkConf.set(s"spark.${MASTER_ENDPOINTS.key}", masterInfo._1.rpcEnv.address.toString)
    sparkConf.set(s"spark.${SPARK_SHUFFLE_WRITER_MODE.key}", mode.toString)
    sparkConf.set("spark.ui.enabled", "false")
    sparkConf
  }

  def combine(sparkSession: SparkSession): collection.Map[Char, (Int, Int)] = {
    val inputRdd = sparkSession.sparkContext.parallelize(sampleSeq, 4)
    val resultWithOutCeleborn = inputRdd
      .combineByKey(
        (k: Int) => (k, 1),
        (acc: (Int, Int), v: Int) => (acc._1 + v, acc._2 + 1),
        (acc1: (Int, Int), acc2: (Int, Int)) => (acc1._1 + acc2._1, acc1._2 + acc2._2))
      .collectAsMap()
    resultWithOutCeleborn
  }

  def repartition(
      sparkSession: SparkSession,
      sequence: immutable.Seq[(Any, Int)] = sampleSeq,
      parallelism: Integer = 2,
      partitions: Integer = 8,
      additionalFilter: (Any) => Boolean = (a) => true): collection.Map[Any, Int] = {
    val inputRdd = sparkSession.sparkContext.parallelize(sequence, parallelism)
    val result = inputRdd
      .repartition(partitions)
      .reduceByKey((acc, v) => acc + v)
      .filter(additionalFilter)
      .collectAsMap()
    result
  }

  def groupBy(sparkSession: SparkSession): collection.Map[Char, String] = {
    val inputRdd = sparkSession.sparkContext.parallelize(sampleSeq, 2)
    val result = inputRdd.groupByKey().sortByKey().collectAsMap()
    result.map(k => (k._1, k._2.toList.sorted.mkString(","))).toMap
  }

  def runsql(sparkSession: SparkSession): Map[String, Long] = {
    import sparkSession.implicits._
    val df = Seq(("fa", "fb"), ("fa1", "fb1"), ("fa2", "fb2"), ("fa3", "fb3")).toDF("fa", "fb")
    df.createOrReplaceTempView("tmp")
    val result = sparkSession.sql("select fa,count(fb) from tmp group by fa order by fa")
    val outMap = result.collect().map(row => row.getString(0) -> row.getLong(1)).toMap
    outMap
  }

  def isClassPresent(className: String, required: Boolean = false): Boolean = {
    try {
      Class.forName(className)
      true
    } catch {
      case _: ClassNotFoundException if !required => false
      case e: LinkageError if !required =>
        // The class exists but its dependencies are incompatible with this
        // Spark/Hadoop combination (for example, an older Hadoop runtime being
        // loaded with a newer hadoop-aws). Treat it as unavailable instead of
        // aborting the whole integration-test module when S3 is optional.
        logWarning(s"Class $className failed to link: ${e.getMessage}")
        false
    }
  }

}
