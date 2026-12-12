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

import ExitProtocolModel._

/**
 * A named scenario. `before` is the code a review comment was made against, which must reproduce
 * `invariant`, so a scenario that passes at head is known to be able to fail. `atPrevious` and
 * `atHead` record whether the PR before H2 and head violate it.
 */
case class Scenario(
    name: String,
    cases: Seq[String],
    invariant: String,
    env: Env,
    before: Option[Variant],
    atPrevious: Boolean,
    atHead: Boolean,
    note: String = "",
    maxStates: Int = 200000)

object ExitProtocolScenarios {
  private val signalOnly = Env(checker = PlainChecker, signal = true, polls = 1)

  val reviewerCases: Seq[Scenario] = Seq(
    Scenario(
      "hook and an in-flight positive poll pick different exit modes",
      Seq("4794575940"),
      "I1",
      Env(checker = PlainChecker, signal = true, polls = 1, sigterm = true),
      Some(previous.copy(name = "before claimShutdownExit", claimUnderLock = false)),
      atPrevious = false,
      atHead = false),
    Scenario(
      "a timed-out drain skips checker cleanup",
      Seq("4794575949"),
      "I9",
      signalOnly.copy(hookRpcLatency = ms(3000), drainInterval = ms(1000), decomTimeout = ms(4000)),
      Some(previous.copy(name = "cleanup only in stop()", cleanupInFinally = false)),
      atPrevious = false,
      atHead = false),
    Scenario(
      "getReason runs after stop closed the checker",
      Seq("4794575951", "4837048115"),
      "I10",
      Env(
        checker = PlainChecker,
        signal = true,
        polls = 1,
        externalStop = true,
        heartbeats = 1,
        masterEvents = Seq(EvDTI),
        hbRpcLatency = ms(20000)),
      Some(previous.copy(
        name = "getReason after trigger, report under lock",
        reasonAfterTrigger = true,
        reportUnderLock = true)),
      atPrevious = false,
      atHead = false),
    Scenario(
      "an invalid interval leaks a constructed checker",
      Seq("4794575975"),
      "I9",
      Env(checker = PlainChecker, invalidInterval = true),
      Some(previous.copy(
        name = "checker built before the interval check",
        validateIntervalFirst = false)),
      atPrevious = false,
      atHead = false),
    Scenario(
      "a NoOp subclass that signals is never polled",
      Seq("4779328722"),
      "I16",
      Env(checker = NoOpSubclassChecker, signal = true, polls = 1),
      Some(previous.copy(name = "isInstanceOf NoOp", noOpByExactClass = false)),
      atPrevious = false,
      atHead = false),
    Scenario(
      "the hook wait keeps the graceful deadline after a decommission is accepted",
      Seq("4837048104"),
      "I5",
      Env(
        checker = PlainChecker,
        signal = true,
        polls = 1,
        sigterm = true,
        gracefulTimeout = ms(2000),
        decomTimeout = ms(8000),
        shufflesDrainAt = Some(ms(7000))),
      Some(previous.copy(
        name = "main: Future.get with the submit-time timeout",
        shmWait = Captured)),
      atPrevious = false,
      atHead = false),
    Scenario(
      "a shorter decommission timeout isn't honored by a wait already running",
      Seq("4856331209"),
      "I5",
      Env(
        checker = PlainChecker,
        signal = true,
        polls = 1,
        sigterm = true,
        gracefulTimeout = ms(2500),
        decomTimeout = ms(100),
        hookRpcLatency = ms(2000)),
      Some(previous.copy(
        name = "before ed664eec5: re-read at the old deadline",
        shmWait = RereadAtDeadline)),
      atPrevious = false,
      atHead = false),
    Scenario(
      "a close() that blocks holds monitor.stop forever",
      Seq("4856331171"),
      "I14",
      Env(checker = PlainChecker, sigterm = true, polls = 1, closeLatency = Never),
      Some(previous.copy(name = "close() inline", boundedClose = false)),
      atPrevious = false,
      atHead = false),
    Scenario(
      "a close() that throws a LinkageError escapes monitor.stop",
      Seq("4856331171"),
      "I14",
      Env(checker = PlainChecker, sigterm = true, polls = 1, closeThrows = true),
      Some(previous.copy(name = "close() inline", boundedClose = false)),
      atPrevious = false,
      atHead = false),
    Scenario(
      "a positive result after a direct stop() still triggers an exit",
      Seq("4856331186"),
      "I13",
      Env(
        checker = PlainChecker,
        signal = true,
        polls = 1,
        externalStop = true,
        checkLatency = ms(20000),
        checkIgnoresInterrupt = true),
      Some(previous.copy(name = "no stopped check", dropSignalAfterStop = false)),
      atPrevious = true,
      atHead = false,
      note =
        "before H2 the window was the gap between the `stopped` check and the trigger"),
    Scenario(
      "the hook can't reach cleanup while a DTI report holds the status lock",
      Seq("4856331195"),
      "I15",
      Env(
        checker = PlainChecker,
        polls = 1,
        sigterm = true,
        heartbeats = 1,
        masterEvents = Seq(EvDTI),
        hbRpcLatency = ms(60000)),
      Some(previous.copy(name = "report under the status lock", reportUnderLock = true)),
      atPrevious = false,
      atHead = false),
    Scenario(
      "a REST decommission is logged as checker-triggered",
      Seq("4896636106"),
      "I3",
      Env(checker = PlainChecker, signal = true, polls = 1, rests = Seq(Rest(EvDecom(None)))),
      None,
      atPrevious = true,
      atHead = false),
    Scenario(
      "a sub-millisecond hook timeout is cut to zero",
      Seq("4896636109"),
      "I6",
      Env(
        otherHook = Some(OtherHook(runsBeforeWorker = true, timeoutUs = 900L, durationUs = 500L)),
        sigterm = true),
      None,
      atPrevious = true,
      atHead = false,
      note = "API level only: the worker passes whole milliseconds"),
    Scenario(
      "a decommission changes the deadline of another hook that is running",
      Seq("4896636111"),
      "I7",
      Env(
        checker = PlainChecker,
        signal = true,
        polls = 1,
        sigterm = true,
        otherHook =
          Some(OtherHook(runsBeforeWorker = true, timeoutUs = ms(1000), durationUs = ms(5000)))),
      None,
      atPrevious = true,
      atHead = false,
      note = "pre-existing on main: configureDecommissionTimeout calls the global updateTimeout"),
    Scenario(
      "a decommission changes the timeout of every registered hook",
      Seq("4780889809"),
      "I7",
      Env(
        checker = PlainChecker,
        signal = true,
        polls = 1,
        otherHook =
          Some(OtherHook(runsBeforeWorker = false, timeoutUs = ms(97000), durationUs = 0L))),
      None,
      atPrevious = true,
      atHead = false,
      note = "pre-existing on main"),
    Scenario(
      "SIGKILL after the pod grace period ends an operator decommission",
      Seq("4856331220"),
      "I19",
      Env(
        rests = Seq(Rest(EvDecom(None))),
        restBeforeSigterm = true,
        sigterm = true,
        decomTimeout = ms(60000),
        gracefulTimeout = ms(60000),
        drainInterval = ms(10000),
        sigkillAfter = Some(ms(30000))),
      None,
      atPrevious = true,
      atHead = true,
      note =
        "deployment invariant: holds only when terminationGracePeriodSeconds covers forceExitTimeout"),
    Scenario(
      "the same drain with a grace period that covers forceExitTimeout",
      Seq("4856331220"),
      "I19",
      Env(
        rests = Seq(Rest(EvDecom(None))),
        restBeforeSigterm = true,
        sigterm = true,
        decomTimeout = ms(60000),
        gracefulTimeout = ms(60000),
        drainInterval = ms(10000),
        sigkillAfter = Some(ms(90000))),
      None,
      atPrevious = false,
      atHead = false))

  /** Scenarios no reviewer raised, aimed at each invariant. */
  val protocolCases: Seq[Scenario] = Seq(
    Scenario(
      "a poll starts between stopped = true and shutdownNow",
      Nil,
      "I11",
      Env(checker = PlainChecker, polls = 3, sigterm = true),
      None,
      atPrevious = true,
      atHead = true,
      note = "documented: no new call starts after the worker has stopped polling"),
    Scenario(
      "close() overlaps a check that ignores its interrupt",
      Nil,
      "I12",
      Env(
        checker = PlainChecker,
        polls = 1,
        sigterm = true,
        checkLatency = ms(20000),
        checkIgnoresInterrupt = true,
        gracefulTimeout = ms(30000)),
      None,
      atPrevious = true,
      atHead = true,
      note = "accepted trade-off of a bounded stop"),
    Scenario(
      "the JVM halts before close() when the shutdown budget is under the stop bound",
      Nil,
      "I9",
      Env(
        checker = PlainChecker,
        polls = 1,
        sigterm = true,
        checkLatency = ms(20000),
        checkIgnoresInterrupt = true,
        gracefulTimeout = ms(2000)),
      None,
      atPrevious = true,
      atHead = true,
      note = "documented: needs a graceful timeout under 5s (default 600s), the stop wait is 5s"),
    Scenario(
      "SHM cancels a decommission drain before the drain's own budget ends",
      Nil,
      "I8",
      Env(
        rests = Seq(Rest(EvDecom(None))),
        restBeforeSigterm = true,
        sigterm = true,
        hookRpcLatency = ms(3000),
        decomTimeout = ms(8000),
        drainInterval = ms(1000)),
      None,
      atPrevious = true,
      atHead = false,
      note = "pre-existing on main: the drain budget started after the master report"),
    Scenario(
      "DTI report ids stay below later heartbeats without the id drawn under the lock",
      Nil,
      "I17",
      Env(heartbeats = 3, masterEvents = Seq(EvDTI, EvRecommission), dtiShufflesEmpty = true),
      None,
      atPrevious = false,
      atHead = false,
      note = "the report and the heartbeats share one thread, so the id needs no lock"),
    Scenario(
      "heartbeats read the status before drawing their call id",
      Nil,
      "I18",
      Env(heartbeats = 2, rests = Seq(Rest(EvDecom(None)))),
      None,
      atPrevious = true,
      atHead = true,
      note = "informational for #3955: call ids don't order the states they report"),
    Scenario(
      "REST answers triggered for an exit it dropped",
      Nil,
      "I3-REST",
      Env(rests = Seq(Rest(EvGraceful), Rest(EvDecom(None)))),
      None,
      atPrevious = true,
      atHead = true,
      note = "pre-existing on main"),
    Scenario(
      "a decommission accepted while another hook runs, then the worker hook",
      Nil,
      "I5",
      Env(
        checker = PlainChecker,
        signal = true,
        polls = 1,
        sigterm = true,
        gracefulTimeout = ms(2000),
        decomTimeout = ms(8000),
        otherHook =
          Some(OtherHook(runsBeforeWorker = true, timeoutUs = ms(1000), durationUs = ms(500)))),
      None,
      atPrevious = false,
      atHead = false))

  /** Several actors at once, explored with seeded random walks past the state budget. */
  val sweeps: Seq[Scenario] = Seq(
    Scenario(
      "sweep: checker, REST, heartbeats, SIGTERM and another hook",
      Nil,
      "*",
      Env(
        checker = PlainChecker,
        signal = true,
        polls = 2,
        sigterm = true,
        rests = Seq(Rest(EvDecom(Some(ms(3000)))), Rest(EvGraceful)),
        heartbeats = 2,
        masterEvents = Seq(EvDTI, EvRecommission),
        hbRpcLatency = ms(1000),
        hookRpcLatency = ms(1500),
        gracefulTimeout = ms(2000),
        decomTimeout = ms(4000),
        checkLatency = ms(500),
        otherHook =
          Some(OtherHook(runsBeforeWorker = true, timeoutUs = ms(1000), durationUs = ms(700)))),
      None,
      atPrevious = true,
      atHead = true),
    Scenario(
      "sweep: graceful config, external stop, interrupt-ignoring check",
      Nil,
      "*",
      Env(
        gracefulConf = true,
        checker = PlainChecker,
        signal = true,
        polls = 2,
        sigterm = true,
        externalStop = true,
        checkLatency = ms(6000),
        checkIgnoresInterrupt = true,
        closeLatency = ms(7000),
        rests = Seq(Rest(EvDecom(None))),
        heartbeats = 1,
        masterEvents = Seq(EvDTI),
        dtiShufflesEmpty = true),
      None,
      atPrevious = true,
      atHead = true),
    Scenario(
      "sweep: everything at once, seeded random walks past 50k states",
      Nil,
      "*",
      Env(
        checker = PlainChecker,
        signal = true,
        polls = 3,
        sigterm = true,
        rests = Seq(Rest(EvDecom(Some(ms(2500)))), Rest(EvGraceful), Rest(EvImmediately)),
        heartbeats = 3,
        masterEvents = Seq(EvDTI, EvRecommission, EvDTI),
        dtiShufflesEmpty = true,
        hbRpcLatency = ms(700),
        hookRpcLatency = ms(1500),
        gracefulTimeout = ms(3000),
        decomTimeout = ms(5000),
        checkLatency = ms(400),
        closeLatency = ms(6000),
        externalStop = true,
        sigkillAfter = Some(ms(30000)),
        otherHook =
          Some(OtherHook(runsBeforeWorker = true, timeoutUs = ms(1000), durationUs = ms(1200)))),
      None,
      atPrevious = true,
      atHead = true,
      maxStates = 50000))

  val all: Seq[Scenario] = reviewerCases ++ protocolCases ++ sweeps
}
