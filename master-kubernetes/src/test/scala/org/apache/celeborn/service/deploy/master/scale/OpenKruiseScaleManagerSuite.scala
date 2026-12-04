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

package org.apache.celeborn.service.deploy.master.scale

import java.io.InterruptedIOException
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.concurrent.{CountDownLatch, TimeoutException, TimeUnit}

import scala.collection.mutable.ArrayBuffer

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import io.fabric8.kubernetes.client.{ConfigBuilder, KubernetesClient, KubernetesClientException}
import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf._
import org.apache.celeborn.common.metrics.WorkerStats
import org.apache.celeborn.common.protocol.PbScaleType
import org.apache.celeborn.common.util.Utils
import org.apache.celeborn.server.common.service.config.{DynamicConfigServiceFactory, FsConfigServiceImpl}

class OpenKruiseScaleManagerSuite extends AnyFunSuite {
  import PendingScaleOutcome._
  import ScaleSubmitResult._

  private val ratioKeys = Seq(
    WorkerStats.MemoryPressureRatio,
    WorkerStats.LastMinuteSystemLoadRatio,
    WorkerStats.DiskUsedRatio)
  private val low = Seq.fill(10)(WorkerStats(ratioKeys.map(_ -> 0.1).toMap))

  test("uses the default three-dimensional count policy in the concrete manager") {
    val conf = new CelebornConf(false).set(SCALE_WORKER_NUMBER_MIN.key, "1")
    withManager(conf) { (manager, _) =>
      assert(manager.target(10, 10, low) == 9)
      assert(manager.target(20, 10, low) == 10)
      assert(manager.target(10, 10, low, 2, 1) == 9)
      assert(manager.target(10, 10, low, 6, 1) == 10)
      ratioKeys.foreach { key =>
        val high = Seq.fill(10)(WorkerStats(low.head.metrics + (key -> 0.9)))
        assert(manager.target(10, 10, high) == 15, key)
      }
    }
  }

  test("a conf-only configured manager uses the shared service and refreshed dynamic policy") {
    val file = Files.createTempFile("openkruise-scale-config", ".yaml")
    val conf = new CelebornConf(false)
      .set(SCALE_WORKER_NUMBER_MIN.key, "1")
      .set(DYNAMIC_CONFIG_STORE_BACKEND.key, classOf[FsConfigServiceImpl].getName)
      .set(DYNAMIC_CONFIG_STORE_FS_PATH.key, file.toString)
      .set(DYNAMIC_CONFIG_REFRESH_INTERVAL.key, "1d")
    def writeConfig(step: Int, percent: Double): Unit = {
      Files.write(
        file,
        ("- level: SYSTEM\n  config:\n" +
          s"    ${SCALE_DOWN_POLICY_STEP_NUMBER.key}: '$step'\n" +
          s"    ${SCALE_DOWN_POLICY_PERCENT.key}: '$percent'\n").getBytes(StandardCharsets.UTF_8))
    }
    try {
      DynamicConfigServiceFactory.reset()
      writeConfig(100, 1.0)
      withManager(conf) { (manager, _) =>
        assert(manager.target(10, 10, low) == 4)
        val sharedService = DynamicConfigServiceFactory.getConfigService(conf)
        writeConfig(2, 0.2)
        sharedService.refreshCache()
        assert(manager.target(10, 10, low) == 8)
        Files.write(file, "- level: SYSTEM\n  config: {}\n".getBytes(StandardCharsets.UTF_8))
        sharedService.refreshCache()
        assert(manager.target(10, 10, low) == 9)
      }
    } finally {
      DynamicConfigServiceFactory.reset()
      Files.deleteIfExists(file)
    }
  }

  test("patches replicas and reserved ordinals together with one conditional merge PATCH") {
    withManager() { (manager, api) =>
      val original = manager.clusterInfo()
      val target = operation(3, Seq(1, 4))
      assert(manager.scale(target, original) == Accepted("8"))
      assert(api.getRequests == 1)
      assert(api.patches.size == 1)
      val patch = api.patches.head
      assert(patch.path("spec").path("replicas").asInt() == 3)
      assert(patch.path("spec").path("reserveOrdinals").toString == "[1,4]")
      assert(patch.path("metadata").path("uid").asText() == "workers-uid")
      assert(patch.path("metadata").path("resourceVersion").asText() == "70")
      assert(api.resource.path("spec").path("serviceName").asText() == "workers")
      assert(api.resource.path("spec").path("updateStrategy").path("type").asText() == "OnDelete")
      assert(api.lastPatchContentType.takeWhile(_ != ';').trim == "application/merge-patch+json")
      val scaled = manager.clusterInfo()
      assert(scaled == ClusterInfo(3, Seq(1, 4), false, "workers-uid", "71", Some(7)))
      assert(manager.scale(operation(6, Seq.empty), scaled) == Accepted("9"))
      assert(api.getRequests == 2)
      assert(api.patches.size == 2)
      assert(api.resource.path("spec").path("replicas").asInt() == 6)
      assert(api.resource.path("spec").path("reserveOrdinals").isEmpty)
    }
  }

  test("rejects stale scale plans and submits a fresh plan after reading the changed StatefulSet") {
    withManager() { (manager, api) =>
      val original = manager.clusterInfo()
      val metadata = api.resource.get("metadata").asInstanceOf[ObjectNode]
      metadata.put("resourceVersion", "71").put("generation", 8)
      val spec = api.resource.get("spec").asInstanceOf[ObjectNode]
      spec.put("replicas", 7).putArray("reserveOrdinals").add(4)
      api.setStatus(8, 7, 7)

      assert(manager.scale(operation(6, Seq.empty), original).isInstanceOf[Rejected])
      assert(api.patches.head.path("metadata").path("resourceVersion").asText() == "70")
      val changed = manager.clusterInfo()
      assert(changed == ClusterInfo(7, Seq(4), true, "workers-uid", "71", Some(8)))
      assert(manager.scale(operation(8, Seq(4)), changed) == Accepted("9"))
      assert(api.patches.last.path("metadata").path("resourceVersion").asText() == "71")
    }
  }

  test("terminates pending operations when a same-name workload has a different UID") {
    withManager() { (manager, api) =>
      val original = manager.clusterInfo()
      val metadata = api.resource.get("metadata").asInstanceOf[ObjectNode]
      metadata.put("uid", "replacement-uid").put("resourceVersion", "88")
      val target = operation(6, Seq(1))

      assert(manager.scale(target, original).isInstanceOf[Rejected])
      val current = manager.clusterInfo()
      assert(current == original.copy(workloadUid = "replacement-uid", platformVersion = "88"))
      Seq(None, Some("8")).foreach { handle =>
        assert(manager.reconcile(target, original, handle, current) == Terminated)
      }
      assert(manager.cancel(target, original, current))
      assert(api.getRequests == 2)
      assert(api.patches.size == 1)
    }
  }

  test("fences an unconfirmed write by advancing resourceVersion without changing the spec") {
    withManager() { (manager, api) =>
      val original = manager.clusterInfo()
      val target = operation(3, Seq(1))
      assert(manager.reconcile(target, original, None, original) == Retryable)
      assert(manager.cancel(target, original, original))
      assert(api.getRequests == 1)
      assert(api.patches.size == 1)
      assert(api.patches.head.path("spec").isMissingNode)
      assert(api.patches.head.path("metadata").path("uid").asText() == "workers-uid")
      assert(api.patches.head.path("metadata").path("resourceVersion").asText() == "70")
      val annotations = api.resource.path("metadata").path("annotations")
      assert(annotations.path("celeborn.apache.org/scale-fence").asText().nonEmpty)
      assert(api.resource.path("metadata").path("generation").asLong() == 7)
      assert(manager.scale(target, original).isInstanceOf[Rejected])
      val fenced = manager.clusterInfo()
      assert(fenced == original.copy(platformVersion = "71"))
      assert(manager.reconcile(target, original, None, fenced) == Terminated)
    }
  }

  test("keeps an unconfirmed operation when the fence response cannot confirm cancellation") {
    withManager() { (manager, api) =>
      val original = manager.clusterInfo()
      val target = operation(3, Seq(1))
      api.ignoreNextPatch = true
      assert(!manager.cancel(target, original, original))
      assert(manager.clusterInfo() == original)
      assert(manager.scale(target, original) == Accepted("8"))
      assert(!manager.cancel(target, original, original))
      val changed = manager.clusterInfo()
      assert(manager.reconcile(target, original, None, changed) == InProgress)
      api.setStatus(observedGeneration = 8, replicas = 3, readyReplicas = 3)
      val settled = manager.clusterInfo()
      assert(manager.reconcile(target, original, None, settled) == Succeeded)
      assert(manager.cancel(target, original, settled))
      assert(api.patches.size == 3)
    }
  }

  test("reconciles observed generations and replica counts using only the supplied state") {
    withManager() { (manager, api) =>
      val original = manager.clusterInfo()
      val target = operation(3, Seq(1, 4))
      assert(manager.scale(target, original) == Accepted("8"))
      val handle = Some("8")

      api.setStatus(observedGeneration = 7, replicas = 3, readyReplicas = 3)
      val oldGeneration = manager.clusterInfo()
      assert(manager.reconcile(target, original, handle, oldGeneration) == InProgress)
      assert(manager.reconcile(target, original, handle, original) == InProgress)
      api.setStatus(observedGeneration = 8, replicas = 5, readyReplicas = 3)
      val oldReplicas = manager.clusterInfo()
      assert(manager.reconcile(target, original, handle, oldReplicas) == InProgress)
      api.setStatus(observedGeneration = 8, replicas = 3, readyReplicas = 1)
      val settled = manager.clusterInfo()
      assert(manager.reconcile(target, original, handle, settled) == Succeeded)
      assert(manager.reconcile(
        target.copy(specWorkerCnt = 4),
        original,
        handle,
        settled) == Terminated)
      assert(api.getRequests == 4)
    }
  }

  test("treats an unverified successful PATCH response as uncertain") {
    withManager() { (manager, api) =>
      val original = manager.clusterInfo()
      api.ignoreNextPatch = true
      val target = operation(6, Seq(1))
      manager.scale(target, original) match {
        case Uncertain(cause) => assert(cause.getMessage.contains("requested worker spec"))
        case result => fail(s"Expected an uncertain submission, got $result")
      }
      assert(manager.clusterInfo() == original)
      assert(manager.scale(target, original) == Accepted("8"))
    }
  }

  test("keeps an operation pending during a retriable pod creation failure") {
    withManager() { (manager, api) =>
      val original = manager.clusterInfo()
      val target = operation(8, Seq.empty)
      assert(manager.scale(target, original) == Accepted("8"))
      val handle = Some("8")
      api.setStatus(observedGeneration = 8, replicas = 5, readyReplicas = 5)
      val status = api.resource.path("status").asInstanceOf[ObjectNode]
      status.putArray("conditions").addObject()
        .put("type", "FailedCreatePod").put("status", "True")
      assert(manager.reconcile(target, original, handle, manager.clusterInfo()) == InProgress)
      status.remove("conditions")
      api.setStatus(observedGeneration = 8, replicas = 8, readyReplicas = 5)
      assert(manager.reconcile(target, original, handle, manager.clusterInfo()) == Succeeded)
    }
  }

  test("propagates a read rejection and can read after access is restored") {
    withManager() { (manager, api) =>
      api.rejectNextGet = true
      assert(intercept[KubernetesClientException](manager.clusterInfo()).getCode == 403)
      assert(manager.clusterInfo() ==
        ClusterInfo(5, Seq(1), true, "workers-uid", "70", Some(7)))
    }
  }

  test("read rejects a nonzero start ordinal") {
    withManager() { (manager, api) =>
      val ordinals = api.resource.path("spec").asInstanceOf[ObjectNode].putObject("ordinals")
      ordinals.put("start", 2)
      val error = intercept[IllegalArgumentException](manager.clusterInfo())
      assert(error.getMessage.contains("spec.ordinals.start"))
      assert(api.getRequests == 1)
      ordinals.put("start", 0)
      assert(manager.clusterInfo().expectedWorkerIndices == Seq(0, 2, 3, 4, 5))
    }
  }

  test("read expands, deduplicates and sorts mixed reserved ordinals") {
    withManager() { (manager, api) =>
      val ordinals = api.resource.path("spec").asInstanceOf[ObjectNode].putArray("reserveOrdinals")
        .add("2-5").add("7").add(9).add(3)
      val state = manager.clusterInfo()
      assert(state.reservedWorkerIndices == Seq(2, 3, 4, 5, 7, 9))
      assert(state.expectedWorkerIndices == Seq(0, 1, 6, 8, 10))
      ordinals.add(1)
      assert(manager.clusterInfo().reservedWorkerIndices == Seq(1, 2, 3, 4, 5, 7, 9))
    }
  }

  test("read rejects invalid reserved ordinals with the field and value in the error") {
    withManager() { (manager, api) =>
      val spec = api.resource.path("spec").asInstanceOf[ObjectNode]
      Seq("5-2", "-1-3", "a-b", "2147483648", "1-2147483648").foreach { value =>
        spec.putArray("reserveOrdinals").add(value)
        val error = intercept[IllegalArgumentException](manager.clusterInfo())
        assert(error.getMessage.contains("spec.reserveOrdinals"))
        assert(error.getMessage.contains(value))
      }
      spec.putArray("reserveOrdinals").add(true)
      assert(intercept[IllegalArgumentException](manager.clusterInfo())
        .getMessage.contains("spec.reserveOrdinals"))
      spec.putArray("reserveOrdinals").add(1.5)
      assert(intercept[IllegalArgumentException](manager.clusterInfo())
        .getMessage.contains("spec.reserveOrdinals"))
    }
  }

  test("stopping an unused manager does not initialize the client") {
    val conf = new CelebornConf(false).set(SCALE_KUBERNETES_WORKER_STATEFULSET.key, "workers")
    val manager = new OpenKruiseScaleManager(conf) {
      override protected def createClient(): KubernetesClient = fail("Unexpected client creation")
    }
    manager.stop()
  }

  test("classifies HTTP rejections, timeout and API errors with one PATCH per submit") {
    withManager() { (manager, api) =>
      val original = manager.clusterInfo()
      val target = operation(6, Seq(1))
      Seq(403, 404, 409, 422).foreach { code =>
        api.patchFailureCode = code
        assert(manager.scale(target, original).isInstanceOf[Rejected], code.toString)
      }
      Seq(408, 429, 500, 503).foreach { code =>
        api.patchFailureCode = code
        manager.scale(target, original) match {
          case Uncertain(cause: KubernetesClientException) => assert(cause.getCode == code)
          case result => fail(s"Expected an uncertain submission for HTTP $code, got $result")
        }
      }
      assert(api.getRequests == 1)
      assert(api.patches.size == 8)
    }
  }

  test("keeps a write uncertain when the API reports an error after applying it") {
    withManager() { (manager, api) =>
      val original = manager.clusterInfo()
      val target = operation(3, Seq(1))
      api.failNextPatchAfterApplying = true
      manager.scale(target, original) match {
        case Uncertain(cause: KubernetesClientException) => assert(cause.getCode == 503)
        case result => fail(s"Expected an uncertain submission, got $result")
      }
      assert(api.getRequests == 1)
      assert(api.patches.size == 1)
      assert(manager.clusterInfo().matchesSpec(target))
    }
  }

  test("keeps a write uncertain when the connection ends after applying it") {
    withManager() { (manager, api) =>
      val original = manager.clusterInfo()
      val target = operation(3, Seq(1))
      api.dropNextPatchResponse = true
      assert(manager.scale(target, original).isInstanceOf[Uncertain])
      assert(api.getRequests == 1)
      assert(api.patches.size == 1)
      assert(manager.clusterInfo().matchesSpec(target))
    }
  }

  test("keeps a write uncertain when the response times out after applying it") {
    val conf = new CelebornConf(false).set("celeborn.test.kubernetes.timeout", "2000")
    withManager(conf) { (manager, api) =>
      val original = manager.clusterInfo()
      val target = operation(3, Seq(1))
      val reply = new CountDownLatch(1)
      api.patchResponseGate = Some(reply)
      try {
        manager.scale(target, original) match {
          case Uncertain(cause) =>
            val causes = Iterator.iterate(cause)(_.getCause).takeWhile(_ != null).toVector
            assert(
              causes.exists {
                case _: TimeoutException => true
                case e: InterruptedIOException => Option(e.getMessage).exists(_.contains("timeout"))
                case _ => false
              },
              causes.mkString(", "))
          case result => fail(s"Expected an uncertain submission, got $result")
        }
      } finally {
        reply.countDown()
      }
      assert(api.getRequests == 1)
      assert(api.patches.size == 1)
      assert(manager.clusterInfo().matchesSpec(target))
    }
  }

  private def operation(replicas: Int, reserved: Seq[Int]): ScaleOperation =
    ScaleOperation(replicas, reserved, Seq.empty, Seq.empty, PbScaleType.NO_SCALE, 0L)

  private def withManager(conf: CelebornConf = new CelebornConf(false))(
      testBody: (ConfiguredOpenKruiseScaleManager, KubernetesApi) => Unit): Unit = {
    val api = new KubernetesApi
    api.server.start()
    conf
      .set(CelebornConf.SCALE_KUBERNETES_NAMESPACE.key, "test")
      .set(CelebornConf.SCALE_KUBERNETES_WORKER_STATEFULSET.key, "workers")
      .set("celeborn.test.kubernetes.api", s"http://127.0.0.1:${api.server.getAddress.getPort}/")
    val manager = Utils.instantiateClassWithCelebornConf[ConfiguredOpenKruiseScaleManager](
      classOf[ConfiguredOpenKruiseScaleManager].getName,
      conf)
    try {
      testBody(manager, api)
    } finally {
      manager.stop()
      api.server.stop(0)
    }
  }

  private class KubernetesApi {
    private val mapper = new ObjectMapper
    private val statefulSetPath =
      "/apis/apps.kruise.io/v1beta1/namespaces/test/statefulsets/workers"
    val patches = new ArrayBuffer[JsonNode]
    var lastPatchContentType: String = _
    @volatile var getRequests = 0
    @volatile var rejectNextGet = false
    @volatile var patchFailureCode = 0
    @volatile var failNextPatchAfterApplying = false
    @volatile var dropNextPatchResponse = false
    @volatile var patchResponseGate = Option.empty[CountDownLatch]
    var ignoreNextPatch = false
    val resource = mapper.readTree("""{
      "apiVersion":"apps.kruise.io/v1beta1","kind":"StatefulSet",
      "metadata":{"name":"workers","namespace":"test","uid":"workers-uid","generation":7,"resourceVersion":"70"},
      "spec":{"replicas":5,"reserveOrdinals":[1],"serviceName":"workers","updateStrategy":{"type":"OnDelete"}},
      "status":{"observedGeneration":7,"replicas":5,"readyReplicas":1}
    }""").asInstanceOf[ObjectNode]
    val server: HttpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/",
      new HttpHandler {
        override def handle(exchange: HttpExchange): Unit = KubernetesApi.this.synchronized {
          (exchange.getRequestMethod, exchange.getRequestURI.getPath) match {
            case ("GET", `statefulSetPath`) =>
              getRequests += 1
              if (rejectNextGet) {
                rejectNextGet = false
                respondFailure(exchange, 403)
              } else {
                respond(exchange, resource)
              }
            case ("PATCH", `statefulSetPath`) =>
              val patch = mapper.readTree(exchange.getRequestBody)
              patches += patch
              lastPatchContentType = exchange.getRequestHeaders.getFirst("Content-Type")
              val metadata = resource.get("metadata").asInstanceOf[ObjectNode]
              val uid = patch.path("metadata").path("uid")
              val version = patch.path("metadata").path("resourceVersion")
              if (patchFailureCode != 0) {
                respondFailure(exchange, patchFailureCode)
              } else if (uid != metadata.get("uid") || version != metadata.get("resourceVersion")) {
                respondFailure(exchange, 409)
              } else {
                if (ignoreNextPatch) {
                  ignoreNextPatch = false
                } else {
                  val specPatch = patch.path("spec")
                  if (!specPatch.isMissingNode) {
                    val spec = resource.get("spec").asInstanceOf[ObjectNode]
                    spec.set[JsonNode]("replicas", specPatch.get("replicas"))
                    spec.set[JsonNode]("reserveOrdinals", specPatch.get("reserveOrdinals"))
                    metadata.put("generation", metadata.path("generation").asLong() + 1)
                  }
                  val annotations = patch.path("metadata").path("annotations")
                  if (!annotations.isMissingNode) {
                    metadata.withObject("/annotations").setAll(annotations.asInstanceOf[ObjectNode])
                  }
                  metadata.put(
                    "resourceVersion",
                    (metadata.path("resourceVersion").asLong() + 1).toString)
                }
                if (failNextPatchAfterApplying) {
                  failNextPatchAfterApplying = false
                  respondFailure(exchange, 503)
                } else if (dropNextPatchResponse || patchResponseGate.nonEmpty) {
                  dropNextPatchResponse = false
                  patchResponseGate.foreach(_.await(10, TimeUnit.SECONDS))
                  exchange.close()
                } else {
                  respond(exchange, resource)
                }
              }
            case _ =>
              exchange.sendResponseHeaders(404, -1)
              exchange.close()
          }
        }
      })

    def setStatus(observedGeneration: Long, replicas: Int, readyReplicas: Int): Unit =
      synchronized {
        val status = resource.get("status").asInstanceOf[ObjectNode]
        status.put("observedGeneration", observedGeneration)
        status.put("replicas", replicas)
        status.put("readyReplicas", readyReplicas)
      }

    private def respondFailure(exchange: HttpExchange, code: Int): Unit = {
      val status = mapper.createObjectNode()
        .put("apiVersion", "v1")
        .put("kind", "Status")
        .put("status", "Failure")
        .put("message", s"Test HTTP error $code")
        .put("code", code)
      if (code == 503) {
        exchange.getResponseHeaders.set("Retry-After", "0")
      }
      respond(exchange, status, code)
    }

    private def respond(exchange: HttpExchange, value: JsonNode, code: Int = 200): Unit = {
      val bytes = value.toString.getBytes(StandardCharsets.UTF_8)
      exchange.getResponseHeaders.set("Content-Type", "application/json")
      exchange.sendResponseHeaders(code, bytes.length)
      val output = exchange.getResponseBody
      try {
        output.write(bytes)
      } finally {
        output.close()
        exchange.close()
      }
    }
  }
}

class ConfiguredOpenKruiseScaleManager(conf: CelebornConf) extends OpenKruiseScaleManager(conf) {

  override protected def createClient(): KubernetesClient = {
    OpenKruiseScaleManager.createClient(new ConfigBuilder()
      .withMasterUrl(conf.get("celeborn.test.kubernetes.api"))
      .withNamespace("test")
      .withAutoConfigure(false)
      .withHttp2Disable(true)
      .withRequestTimeout(conf.getInt("celeborn.test.kubernetes.timeout", 10000))
      .build())
  }

  def target(
      registeredWorkerCnt: Int,
      specWorkerCnt: Int,
      workerStats: Seq[WorkerStats],
      exclWorkerCnt: Int = 0,
      unaccountedExclWorkerCnt: Int = 0): Int = {
    calculateScaleTarget(
      registeredWorkerCnt,
      specWorkerCnt,
      workerStats,
      exclWorkerCnt,
      unaccountedExclWorkerCnt).targetSpecWorkerCnt
  }

  def clusterInfo(): ClusterInfo = getCurrentClusterInfo()

  def scale(operation: ScaleOperation, observed: ClusterInfo): ScaleSubmitResult =
    submitScaleOperation(operation, observed)

  def cancel(operation: ScaleOperation, observed: ClusterInfo, current: ClusterInfo): Boolean =
    cancelUnconfirmedScaleOperation(
      operation,
      observed.workloadUid,
      observed.platformVersion,
      current)

  def reconcile(
      operation: ScaleOperation,
      observed: ClusterInfo,
      operationId: Option[String],
      current: ClusterInfo): PendingScaleOutcome =
    reconcileScaleOperation(
      operation,
      observed.workloadUid,
      observed.platformVersion,
      operationId,
      current)
}
