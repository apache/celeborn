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

package org.apache.celeborn.service.deploy.worker.decommission.protocol

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import scala.collection.mutable

import ExitProtocolModel._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/**
 * Explores every scenario in [[ExitProtocolScenarios]] against the code a review comment was made
 * against, head, and the proposal, and writes every violation with its shortest-found trace to
 * target/exit-protocol-report.md.
 */
class ExitProtocolHarnessSuite extends AnyFunSuite with BeforeAndAfterAll {

  private val report = mutable.ArrayBuffer[String]()

  private def run(s: Scenario, v: Variant): Exploration =
    ExitProtocolExplorer.explore(new ExitProtocolModel(v, s.env), maxStates = s.maxStates)

  private def describe(s: Scenario, v: Variant, e: Exploration): Unit = {
    val mode = if (e.exhaustive) "exhaustive" else s"budget hit, ${e.walks} seeded walks"
    report += s"### ${v.name}: ${e.states} states, $mode"
    if (e.found.isEmpty) report += "\nNo violations.\n"
    e.found.toSeq.sortBy(_._1).foreach { case (_, (viol, trace)) =>
      report += s"\n- **${viol.id}** ${viol.detail} (${trace.size} steps)"
      report += trace.map(t => s"    1. $t").mkString("\n")
    }
    report += ""
  }

  ExitProtocolScenarios.all.foreach { s =>
    test(s"${s.invariant}: ${s.name}") {
      report += s"## ${s.name}"
      report += s"cases: ${if (s.cases.isEmpty) "none" else s.cases.mkString(", ")}; " +
        s"invariant: ${s.invariant}${if (s.note.nonEmpty) s"; ${s.note}" else ""}\n"
      val mismatches = mutable.ArrayBuffer[String]()
      def expect(v: Variant, want: Boolean): Unit = {
        val e = run(s, v)
        describe(s, v, e)
        if (s.invariant != "*" && e.ids.contains(s.invariant) != want) {
          mismatches += s"${v.name}: expected ${s.invariant} violated=$want, found ${e.ids.mkString(",")}"
        }
      }
      s.before.foreach(expect(_, s.invariant != "I17"))
      expect(head, s.atHead)
      expect(proposal, s.withProposal)
      assert(mismatches.isEmpty, mismatches.mkString("\n"))
    }
  }

  override def afterAll(): Unit = {
    try {
      val out = Paths.get("target", "exit-protocol-report.md")
      Files.createDirectories(out.getParent)
      Files.write(out, report.mkString("\n").getBytes(StandardCharsets.UTF_8))
    } finally {
      super.afterAll()
    }
  }
}
