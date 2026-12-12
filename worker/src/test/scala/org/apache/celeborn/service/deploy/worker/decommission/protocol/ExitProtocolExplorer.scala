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

import scala.collection.mutable
import scala.util.Random

import ExitProtocolModel._

/** Result of exploring one scenario: the first trace that reaches each violation. */
case class Exploration(
    states: Int,
    exhaustive: Boolean,
    walks: Int,
    found: Map[String, (Violation, Seq[String])]) {
  def ids: Set[String] = found.keySet.map(_.takeWhile(_ != ':'))
}

object ExitProtocolExplorer {

  private def key(v: Violation): String = s"${v.id}: ${v.detail}"

  /**
   * Depth-first search over every interleaving, deduplicating worlds. Invariants are checked after
   * every step and at terminal worlds. Falls back to seeded random walks when the state budget
   * runs out, so a scenario too big for exhaustive search still gets broad coverage.
   */
  def explore(
      model: ExitProtocolModel,
      maxStates: Int = 200000,
      maxDepth: Int = 200,
      walks: Int = 2000,
      seed: Long = 3939L): Exploration = {
    val found = mutable.LinkedHashMap[String, (Violation, Seq[String])]()
    def note(vs: Seq[Violation], trace: List[String]): Unit =
      vs.foreach { v => if (!found.contains(key(v))) found(key(v)) = (v, trace.reverse) }

    val init = model.initial
    note(model.stateInvariants(init), Nil)
    val seen = mutable.HashSet[World](init)
    // An explicit stack keeps deep scenarios off the JVM stack.
    val stack = mutable.ArrayStack[(World, List[String], Int)]((init, Nil, 0))
    var budgetHit = false
    while (stack.nonEmpty && !budgetHit) {
      val (w, trace, depth) = stack.pop()
      val next = model.steps(w)
      if (next.isEmpty) note(model.terminalInvariants(w), trace)
      if (depth < maxDepth) {
        next.foreach { case (label, w2, vs) =>
          val t2 = label :: trace
          note(vs, t2)
          note(model.stateInvariants(w2), t2)
          if (!seen.contains(w2)) {
            if (seen.size >= maxStates) budgetHit = true
            else {
              seen += w2
              stack.push((w2, t2, depth + 1))
            }
          }
        }
      }
    }

    var walked = 0
    if (budgetHit) {
      val rnd = new Random(seed)
      while (walked < walks) {
        var w = init
        var trace = List.empty[String]
        var depth = 0
        var done = false
        while (!done && depth < maxDepth * 4) {
          val next = model.steps(w)
          if (next.isEmpty) {
            note(model.terminalInvariants(w), trace)
            done = true
          } else {
            val (label, w2, vs) = next(rnd.nextInt(next.size))
            trace = label :: trace
            note(vs, trace)
            note(model.stateInvariants(w2), trace)
            w = w2
            depth += 1
          }
        }
        walked += 1
      }
    }
    Exploration(seen.size, !budgetHit, walked, found.toMap)
  }
}
