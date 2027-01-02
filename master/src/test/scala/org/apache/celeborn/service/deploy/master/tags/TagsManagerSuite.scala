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

package org.apache.celeborn.service.deploy.master.tags

import java.util.{Collection => JCollection, Map => JMap, Set => JSet}
import java.util.function.Supplier

import scala.collection.JavaConverters.{mapAsJavaMapConverter, seqAsJavaListConverter, setAsJavaSetConverter}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.metrics.source.AbstractSource
import org.apache.celeborn.server.common.service.config.DynamicConfigServiceFactory

class TagsManagerSuite extends CelebornFunSuite {
  private var tagsManager: TagsManager = _

  private val TAG1 = "tag1"
  private val TAG2 = "tag2"

  private val WORKER1 = new WorkerInfo("host1", 111, 112, 113, 114, 115)
  private val WORKER2 = new WorkerInfo("host2", 211, 212, 213, 214, 215)
  private val WORKER3 = new WorkerInfo("host3", 311, 312, 313, 314, 315)

  private val workers = List(WORKER1, WORKER2, WORKER3).asJava

  private val user = UserIdentifier("tenant_01", "Jerry")

  override def beforeEach(): Unit = {
    super.beforeEach()
    DynamicConfigServiceFactory.reset()
  }

  test("test tags manager") {
    tagsManager = new TagsManager(Option(null))

    tagsManager.addTagToWorker(TAG1, WORKER1.toUniqueId)
    tagsManager.addTagToWorker(TAG1, WORKER2.toUniqueId)

    tagsManager.addTagToWorker(TAG2, WORKER2.toUniqueId)
    tagsManager.addTagToWorker(TAG2, WORKER3.toUniqueId)

    {
      val taggedWorkers = tagsManager.getTaggedWorkers(user, TAG1, workers)
      assert(taggedWorkers.size == 2)
      assert(taggedWorkers.contains(WORKER1))
      assert(taggedWorkers.contains(WORKER2))
      assert(!taggedWorkers.contains(WORKER3))
    }

    {
      val taggedWorkers = tagsManager.getTaggedWorkers(user, TAG2, workers)
      assert(taggedWorkers.size == 2)
      assert(!taggedWorkers.contains(WORKER1))
      assert(taggedWorkers.contains(WORKER2))
      assert(taggedWorkers.contains(WORKER3))
    }

    {
      // Test get tags for cluster
      val tags = tagsManager.getTagsForCluster
      assert(tags.size == 2)
      assert(tags.contains(TAG1))
      assert(tags.contains(TAG2))
    }

    {
      // Test an unknown tag
      val taggedWorkers = tagsManager.getTaggedWorkers(user, "unknown-tag", workers)
      assert(taggedWorkers.isEmpty)
    }

    {
      // Test get tags for worker
      val tagsWorker1 = tagsManager.getTagsForWorker(WORKER1)
      assert(tagsWorker1.size == 1)
      assert(tagsWorker1.contains(TAG1))

      val tagsWorker2 = tagsManager.getTagsForWorker(WORKER2)
      assert(tagsWorker2.size == 2)
      assert(tagsWorker2.contains(TAG1))
      assert(tagsWorker2.contains(TAG2))

      val tagsWorker3 = tagsManager.getTagsForWorker(WORKER3)
      assert(tagsWorker3.size == 1)
      assert(tagsWorker3.contains(TAG2))

      // Untagged worker
      val untaggedWorker = new WorkerInfo("host4", 999, 999, 999, 999, 999)
      val tagsUntaggedWorker = tagsManager.getTagsForWorker(untaggedWorker)
      assert(tagsUntaggedWorker.isEmpty)
    }

    {
      // Remove tag from worker
      tagsManager.removeTagFromWorker(TAG1, WORKER2.toUniqueId)
      val taggedWorkers = tagsManager.getTaggedWorkers(user, TAG1, workers)
      assert(taggedWorkers.size == 1)
      assert(taggedWorkers.contains(WORKER1))
      assert(!taggedWorkers.contains(WORKER2))
      assert(!taggedWorkers.contains(WORKER3))
    }

    {
      // Remove tag from cluster
      tagsManager.removeTagFromCluster(TAG1)
      val taggedWorkers = tagsManager.getTaggedWorkers(user, TAG1, workers)
      assert(taggedWorkers.isEmpty)

      val tags = tagsManager.getTagsForCluster
      assert(tags.size == 1)
      assert(tags.contains(TAG2))
    }
  }

  test("test tags expression with multiple tags") {
    tagsManager = new TagsManager(Option(null))

    // Tag1
    tagsManager.addTagToWorker(TAG1, WORKER1.toUniqueId)
    tagsManager.addTagToWorker(TAG1, WORKER2.toUniqueId)

    // Tag2
    tagsManager.addTagToWorker(TAG2, WORKER2.toUniqueId)
    tagsManager.addTagToWorker(TAG2, WORKER3.toUniqueId)

    {
      val taggedWorkers = tagsManager.getTaggedWorkers(user, "tag1,tag2", workers)
      assert(taggedWorkers.size == 1)
      assert(!taggedWorkers.contains(WORKER1))
      assert(taggedWorkers.contains(WORKER2))
      assert(!taggedWorkers.contains(WORKER3))
    }

    {
      val taggedWorkers = tagsManager.getTaggedWorkers(user, "tag1,tag3", workers)
      assert(taggedWorkers.size == 0)
    }
  }

  test("test tags manager with config service") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.DYNAMIC_CONFIG_STORE_BACKEND, "FS")
    conf.set(
      CelebornConf.DYNAMIC_CONFIG_STORE_FS_PATH.key,
      getTestResourceFile("dynamicConfig-tags.yaml").getPath)
    val configService = DynamicConfigServiceFactory.getConfigService(conf)

    tagsManager = new TagsManager(Option(configService))

    {
      // preferClientTagsExpr: true
      val taggedWorkers = tagsManager.getTaggedWorkers(user, TAG1, workers)
      assert(taggedWorkers.size == 2)
      assert(taggedWorkers.contains(WORKER1))
      assert(taggedWorkers.contains(WORKER2))
      assert(!taggedWorkers.contains(WORKER3))
    }

    {
      // preferClientTagsExpr: true
      val taggedWorkers = tagsManager.getTaggedWorkers(user, TAG2, workers)
      assert(taggedWorkers.size == 2)
      assert(!taggedWorkers.contains(WORKER1))
      assert(taggedWorkers.contains(WORKER2))
      assert(taggedWorkers.contains(WORKER3))
    }

    {
      // preferClientTagsExpr: false, adminTagsExpr: "tag1"
      val user = UserIdentifier("tenant_01", "Tom")
      val taggedWorkers = tagsManager.getTaggedWorkers(user, "tag1,tag2", workers)
      assert(taggedWorkers.size == 2)
      assert(taggedWorkers.contains(WORKER1))
      assert(taggedWorkers.contains(WORKER2))
      assert(!taggedWorkers.contains(WORKER3))
    }

    {
      // preferClientTagsExpr: false, adminTagsExpr: ""
      val user = UserIdentifier("tenant_01", "Robin")
      val taggedWorkers = tagsManager.getTaggedWorkers(user, "tag1", workers)
      assert(taggedWorkers.size == 3)
      assert(taggedWorkers.contains(WORKER1))
      assert(taggedWorkers.contains(WORKER2))
      assert(taggedWorkers.contains(WORKER3))
    }
  }

  private class FixedTagsProvider(tags: Map[String, Set[String]]) extends WorkerTagsProvider {
    override def initialize(
        conf: CelebornConf,
        registeredWorkers: Supplier[JCollection[WorkerInfo]],
        metricsSource: AbstractSource): Unit = {}

    override def getTags: JMap[String, JSet[String]] =
      tags.map { case (tag, ids) => tag -> ids.asJava }.asJava
  }

  test("provider tags are merged with config service tags") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.DYNAMIC_CONFIG_STORE_BACKEND, "FS")
    conf.set(
      CelebornConf.DYNAMIC_CONFIG_STORE_FS_PATH.key,
      getTestResourceFile("dynamicConfig-tags.yaml").getPath)
    val configService = DynamicConfigServiceFactory.getConfigService(conf)
    val provider = new FixedTagsProvider(Map(
      TAG1 -> Set(WORKER3.toUniqueId),
      "zone=a" -> Set(WORKER1.toUniqueId, WORKER3.toUniqueId)))
    tagsManager = new TagsManager(Option(configService), Seq(provider))

    // tag1 is WORKER1 and WORKER2 in the config file, the provider adds WORKER3.
    val union = tagsManager.getTaggedWorkers(user, TAG1, workers)
    assert(union.size == 3)

    val zone = tagsManager.getTaggedWorkers(user, "zone=a", workers)
    assert(zone.size == 2)
    assert(zone.contains(WORKER1))
    assert(zone.contains(WORKER3))

    val both = tagsManager.getTaggedWorkers(user, "zone=a,tag2", workers)
    assert(both.size == 1)
    assert(both.contains(WORKER3))

    // The config service's own tags are left untouched.
    assert(!configService.getSystemConfigFromCache.getTags.get(TAG1).contains(WORKER3.toUniqueId))
  }

  test("provider tags are merged with tags added through the master") {
    val provider = new FixedTagsProvider(Map("zone=a" -> Set(WORKER2.toUniqueId)))
    tagsManager = new TagsManager(Option(null), Seq(provider))
    tagsManager.addTagToWorker(TAG1, WORKER1.toUniqueId)

    assert(tagsManager.getTaggedWorkers(user, TAG1, workers).size == 1)
    val zone = tagsManager.getTaggedWorkers(user, "zone=a", workers)
    assert(zone.size == 1)
    assert(zone.contains(WORKER2))
  }

  test("a failing provider is skipped") {
    val failing = new FixedTagsProvider(Map.empty) {
      override def getTags: JMap[String, JSet[String]] = throw new IllegalStateException("boom")
    }
    tagsManager = new TagsManager(Option(null), Seq(failing))
    tagsManager.addTagToWorker(TAG1, WORKER1.toUniqueId)
    assert(tagsManager.getTaggedWorkers(user, TAG1, workers).size == 1)
  }

  test("a null tag or worker set from a provider is ignored") {
    val nullSet = new FixedTagsProvider(Map.empty) {
      override def getTags: JMap[String, JSet[String]] = {
        val m = new java.util.HashMap[String, JSet[String]]()
        m.put("zone=a", null)
        m.put(null, Set(WORKER1.toUniqueId).asJava)
        m.put("zone=b", Set(WORKER2.toUniqueId).asJava)
        m
      }
    }
    tagsManager = new TagsManager(Option(null), Seq(nullSet))
    assert(tagsManager.getTaggedWorkers(user, "zone=a", workers).isEmpty)
    val zoneB = tagsManager.getTaggedWorkers(user, "zone=b", workers)
    assert(zoneB.size == 1)
    assert(zoneB.contains(WORKER2))
  }

  test("providers are loaded by class name and broken ones are skipped") {
    val conf = new CelebornConf()
    conf.set(
      CelebornConf.MASTER_TAGS_PROVIDERS.key,
      Seq(
        classOf[WorkerCountTagsProvider].getName,
        classOf[FailingInitTagsProvider].getName,
        "org.apache.celeborn.service.deploy.master.tags.StaticInitFailingTagsProvider",
        "org.apache.celeborn.NoSuchProvider").mkString(","))
    val source = new org.apache.celeborn.service.deploy.master.MasterSource(conf)
    val providers = TagsManager.loadProviders(conf, () => workers, source)

    assert(providers.size == 1)
    tagsManager = new TagsManager(Option(null), providers)
    assert(tagsManager.getTaggedWorkers(user, "workers=3", workers).size == 3)
  }
}

class WorkerCountTagsProvider extends WorkerTagsProvider {
  private var tags: JMap[String, JSet[String]] = _

  override def initialize(
      conf: CelebornConf,
      registeredWorkers: Supplier[JCollection[WorkerInfo]],
      metricsSource: AbstractSource): Unit = {
    val ids = new java.util.HashSet[String]()
    registeredWorkers.get().forEach(new java.util.function.Consumer[WorkerInfo] {
      override def accept(w: WorkerInfo): Unit = ids.add(w.toUniqueId)
    })
    tags = java.util.Collections.singletonMap[String, JSet[String]](s"workers=${ids.size}", ids)
  }

  override def getTags: JMap[String, JSet[String]] = tags
}

class FailingInitTagsProvider extends WorkerTagsProvider {
  override def initialize(
      conf: CelebornConf,
      registeredWorkers: Supplier[JCollection[WorkerInfo]],
      metricsSource: AbstractSource): Unit = throw new IllegalStateException("not in a pod")

  override def getTags: JMap[String, JSet[String]] = java.util.Collections.emptyMap()
}
