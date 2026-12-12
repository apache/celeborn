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

/**
 * An explicit-state model of the worker exit protocol: WorkerStatusManager, the worker shutdown
 * hook, DecommissionSignalMonitor, ShutdownHookManager, the heartbeat thread, REST exits and the
 * JVM. Each actor step is one atomic step of the real code; a step under the status lock is one
 * step. The explorer runs every interleaving up to a depth bound and checks the invariants after
 * every step. Time is logical: a tick jumps the clock to the next pending deadline, so any running
 * step can also be arbitrarily delayed.
 *
 * `Variant` switches select the code at head, at the PR before its exit decision was reworked, or
 * at the commit a review comment was made against, so a scenario can show both that it reproduces
 * the reported bug and whether head still has it.
 */
object ExitProtocolModel {

  // ---- worker states, WorkerStatusManager.scala ----
  sealed trait St
  case object Normal extends St
  case object InDTI extends St
  case object Idle extends St
  case object InGraceful extends St
  case object InDecom extends St
  case object InExit extends St
  case object Exit extends St

  val exitStates: Set[St] = Set(InExit, Exit, InDecom, InGraceful)
  val allowed: Map[St, Set[St]] = Map(
    Normal -> Set[St](InGraceful, InExit, InDecom, InDTI),
    InDTI -> Set[St](Normal, Idle, InGraceful, InExit, InDecom),
    Idle -> Set[St](Normal, InGraceful, InExit, InDecom),
    InGraceful -> Set[St](Exit),
    InDecom -> Set[St](Exit),
    InExit -> Set[St](Exit))

  sealed trait Mode
  case object Immediately extends Mode
  case object Graceful extends Mode
  case object Decom extends Mode

  sealed trait Ev
  case class EvDecom(timeoutUs: Option[Long]) extends Ev
  case object EvGraceful extends Ev
  case object EvImmediately extends Ev
  case object EvDTI extends Ev
  case object EvRecommission extends Ev

  def modeOf(s: St): Option[Mode] = s match {
    case InExit => Some(Immediately)
    case InGraceful => Some(Graceful)
    case InDecom => Some(Decom)
    case _ => None
  }

  def ms(x: Long): Long = x * 1000L // the model's clock is in microseconds
  val Never: Long = Long.MaxValue / 4

  // ---- code variants ----
  sealed trait ShmWait

  /** main: future.get(timeout) with the timeout read when the hook was submitted. */
  case object Captured extends ShmWait

  /** before ed664eec5: re-reads the timeout only when the old deadline passes. */
  case object RereadAtDeadline extends ShmWait

  /** before H2: waits on the entry, setTimeout wakes it, deadline recomputed live. */
  case object LiveNotify extends ShmWait

  /** head: SHM asks the hook for its timeout at submit, and that call claims the exit mode. */
  case object ClaimAtSubmit extends ShmWait

  sealed trait ShmUpdate
  case object UpdateAll extends ShmUpdate // main and before H2: ShutdownHookManager.updateTimeout
  case object UpdateWorkerOnly extends ShmUpdate // reverted 027 patch
  case object UpdateNone extends ShmUpdate // head: the worker never mutates SHM

  case class Variant(
      name: String,
      claimUnderLock: Boolean = true, // 4794575940, fixed by claimShutdownExit
      reportUnderLock: Boolean = false, // 4856331195, fixed by 767d35012
      reportIdUnderLock: Boolean = true, // 3e7633ca5, reverted
      shmWait: ShmWait = LiveNotify, // 4837048104, 4856331209
      msTruncation: Boolean = true, // 4896636109: HookEntry.getTimeoutMs truncates
      shmUpdate: ShmUpdate = UpdateAll, // 4896636111, 4780889809
      attributionByReturn: Boolean = false, // 4896636106
      cleanupInFinally: Boolean = true, // 4794575949
      dropSignalAfterStop: Boolean = true, // 4856331186
      boundedClose: Boolean = true, // 4856331171
      reasonAfterTrigger: Boolean = false, // 4794575951, 4837048115
      noOpByExactClass: Boolean = true, // 4794575922
      validateIntervalFirst: Boolean = true, // 4794575975
      drainToEntryDeadline: Boolean =
        false, // head: drain to a deadline taken before the RPC, not D after it
      triggerUnderLock: Boolean = false) // head: stopped check and trigger under triggerLock

  /** The PR at 3e7633ca5, before the exit decision was reworked (H2). */
  val previous: Variant = Variant("before H2, 3e7633ca5")

  /** One decision, claimed when SHM reads the worker hook's timeout. */
  val head: Variant = previous.copy(
    name = "head",
    reportIdUnderLock = false,
    shmWait = ClaimAtSubmit,
    msTruncation = false,
    shmUpdate = UpdateNone,
    attributionByReturn = true,
    drainToEntryDeadline = true,
    triggerUnderLock = true)

  // ---- scenario environment ----
  sealed trait CheckerKind
  case object NoOpChecker extends CheckerKind
  case object NoOpSubclassChecker extends CheckerKind
  case object PlainChecker extends CheckerKind

  case class Rest(ev: Ev)

  case class Env(
      gracefulConf: Boolean = false,
      gracefulTimeout: Long = ms(2000),
      decomTimeout: Long = ms(8000),
      drainInterval: Long = ms(1000),
      exitDelay: Long = ms(10000),
      stopTimeout: Long = ms(5000),
      hookRpcLatency: Long = 0L,
      hbRpcLatency: Long = 0L,
      rests: Seq[Rest] = Nil,
      masterEvents: Seq[Ev] = Nil,
      heartbeats: Int = 0,
      dtiShufflesEmpty: Boolean = false,
      signal: Boolean = false,
      checker: CheckerKind = NoOpChecker,
      polls: Int = 2,
      pollInterval: Long = ms(1000),
      hbInterval: Long = ms(1000),
      checkLatency: Long = 0L,
      checkIgnoresInterrupt: Boolean = false,
      closeLatency: Long = 0L,
      closeThrows: Boolean = false,
      sigterm: Boolean = false,
      sigkillAfter: Option[Long] = None,
      otherHook: Option[OtherHook] = None,
      apiSetOtherTimeoutUs: Option[Long] = None,
      externalStop: Boolean = false,
      shufflesDrainAt: Option[Long] = None,
      invalidInterval: Boolean = false,
      restBeforeSigterm: Boolean = false)

  /** Another hook registered with SHM in the same JVM, e.g. a second worker in a MiniCluster. */
  case class OtherHook(runsBeforeWorker: Boolean, timeoutUs: Long, durationUs: Long)

  // ---- world ----
  case class Entry(
      name: String,
      timeoutUs: Long,
      registeredUs: Long,
      startAt: Long = -1,
      captured: Long = -1,
      started: Boolean = false,
      finished: Boolean = false,
      cancelled: Boolean = false)

  case class Msg(kind: String, id: Long, version: Int, episode: Int, afterRecommissions: Set[Int])

  case class Hook(
      pc: String = "notStarted",
      mode: Option[Mode] = None,
      stopKind: Option[Mode] = None,
      interrupted: Boolean = false,
      rpcEnd: Long = -1,
      drainEnd: Long = -1,
      bodyAt: Long = -1,
      ret: String = "")

  case class Mon(
      constructed: Boolean = false,
      started: Boolean = false,
      stopped: Boolean = false,
      stopOwner: Option[String] = None,
      schedShut: Boolean = false,
      triggered: Boolean = false,
      closing: Boolean = false,
      closed: Boolean = false,
      closeEnd: Long = -1,
      stopStart: Long = -1,
      awaitDeadline: Long = -1,
      joinDeadline: Long = -1)

  case class Chk(
      pc: String = "idle",
      nextAt: Long = 0L,
      pollsLeft: Int = 0,
      callEnd: Long = -1,
      interrupted: Boolean = false,
      accepted: Boolean = false)

  case class Hb(
      pc: String = "b0",
      nextAt: Long = 0L,
      left: Int = 0,
      evIdx: Int = 0,
      statusVersion: Int = 0,
      reportId: Long = -1,
      reportVersion: Int = 0,
      rpcEnd: Long = -1)

  case class World(
      clock: Long = 0L,
      st: St = Normal,
      version: Int = 0,
      exitType: Mode = Immediately,
      firstExitType: Option[Mode] = None,
      acceptedExits: Int = 0,
      shutdownFlag: Boolean = false,
      lockOwner: Option[String] = None,
      decomTimeout: Long = 0L,
      // jvm and SHM
      jvmShutdown: Boolean = false,
      sigtermAt: Long = -1,
      shmPc: String = "idle",
      shmIdx: Int = 0,
      shmHaltAt: Long = -1,
      entries: Vector[Entry] = Vector.empty,
      execRunning: Option[String] = None,
      halted: Boolean = false,
      otherEnd: Long = -1,
      apiDone: Boolean = false,
      // actors
      initPc: String = "done",
      hook: Hook = Hook(),
      mon: Mon = Mon(),
      chk: Chk = Chk(),
      hb: Hb = Hb(),
      rests: Vector[String] = Vector.empty,
      extWakes: Vector[Long] = Vector.empty,
      rptPending: Int = 0,
      extStopPc: String = "done",
      signalOn: Boolean = false,
      signalPc: String = "done",
      sigtermPc: String = "done",
      // master ordering
      callCounter: Long = 0L,
      episode: Int = 0,
      recommissioned: Set[Int] = Set.empty,
      msgs: Vector[Msg] = Vector.empty)

  case class Violation(id: String, detail: String)
}

class ExitProtocolModel(val v: ExitProtocolModel.Variant, val env: ExitProtocolModel.Env) {
  import ExitProtocolModel._

  // ---- initial world ----
  def initial: World = {
    val workerEntry = Entry("worker", env.gracefulTimeout, env.gracefulTimeout)
    val entries = env.otherHook match {
      case Some(o) =>
        val other = Entry("other", o.timeoutUs, o.timeoutUs)
        if (o.runsBeforeWorker) Vector(other, workerEntry) else Vector(workerEntry, other)
      case None => Vector(workerEntry)
    }
    World(
      exitType = if (env.gracefulConf) Graceful else Immediately,
      decomTimeout = env.decomTimeout,
      entries = entries,
      initPc = if (env.invalidInterval) "init0" else "done",
      mon = if (env.invalidInterval) Mon() else Mon(constructed = true, started = polls),
      chk = Chk(pollsLeft = env.polls, nextAt = env.pollInterval),
      hb = Hb(left = env.heartbeats, nextAt = env.hbInterval),
      rests = Vector.fill(env.rests.size)("pending"),
      signalPc = if (env.signal) "off" else "done",
      sigtermPc = if (env.sigterm) "pending" else "done",
      extStopPc = if (env.externalStop) "ms0" else "done")
  }

  // DecommissionSignalMonitor.start, DecommissionSignalMonitor.scala
  private def polls: Boolean = env.checker match {
    case NoOpChecker => false
    case NoOpSubclassChecker => v.noOpByExactClass
    case PlainChecker => true
  }

  // ---- helpers ----
  private type Out = Seq[(String, World, Seq[Violation])]
  private def one(label: String, w: World, vs: Violation*): Out = Seq((label, w, vs.toSeq))

  private def lockFree(w: World, me: String): Boolean =
    w.lockOwner.isEmpty || w.lockOwner.contains(me)

  private def drawId(w: World): (World, Long) =
    (w.copy(callCounter = w.callCounter + 1), w.callCounter)

  // WorkerStatusManager.transitionState, WorkerStatusManager.scala
  private def transitionState(w: World, s: St): World =
    if (allowed(w.st).contains(s)) {
      val w2 = w.copy(st = s, version = w.version + 1)
      if (exitStates.contains(s) && w.firstExitType.isEmpty)
        w2.copy(firstExitType = Some(w2.exitType))
      else w2
    } else w

  private def effTimeout(e: Entry): Long =
    if (v.msTruncation) (e.timeoutUs / 1000L) * 1000L else e.timeoutUs

  // Worker.configureDecommissionTimeout, Worker.scala
  private def configureTimeout(w: World, t: Option[Long]): World = {
    val d = t.getOrElse(env.decomTimeout)
    val entries = v.shmUpdate match {
      case UpdateAll => w.entries.map(_.copy(timeoutUs = d))
      case UpdateWorkerOnly =>
        w.entries.map(e => if (e.name == "worker") e.copy(timeoutUs = d) else e)
      case UpdateNone => w.entries
    }
    w.copy(decomTimeout = d, entries = entries)
  }

  // WorkerStatusManager.exit, WorkerStatusManager.scala, plus startDecommission and the
  // exit thread.
  private def exit(w0: World, m: Mode): World = {
    val w = w0.copy(exitType = m)
    val w2 = m match {
      case Immediately => transitionState(w, InExit)
      case Graceful => transitionState(w, InGraceful)
      case Decom =>
        transitionState(w, InDecom).copy(shutdownFlag = true, rptPending = w.rptPending + 1)
    }
    w2.copy(
      extWakes = w2.extWakes :+ (w2.clock + env.exitDelay),
      acceptedExits = w2.acceptedExits + 1)
  }

  private def checkIfNeed(w: World): World =
    if (w.st == InDTI && w.shutdownFlag && env.dtiShufflesEmpty) transitionState(w, Idle) else w

  /**
   * WorkerStatusManager.transition, WorkerStatusManager.scala. One atomic step under the
   * status lock. Returns the world, whether the event moved the state, and the DTI report id.
   */
  private def transition(w0: World, ev: Ev): (World, Boolean, Option[Long]) = {
    if (exitStates.contains(w0.st)) return (w0, false, None)
    val w = checkIfNeed(w0)
    ev match {
      case EvDTI if w.st == Normal =>
        val w2 = transitionState(w.copy(shutdownFlag = true), InDTI).copy(episode = w.episode + 1)
        if (v.reportIdUnderLock) {
          val (w3, id) = drawId(w2)
          (w3, true, Some(id))
        } else (w2, true, Some(-1L))
      case EvRecommission if w.st == InDTI || w.st == Idle =>
        val w2 = transitionState(w.copy(shutdownFlag = false), Normal)
        (w2.copy(recommissioned = w2.recommissioned + w2.episode), true, None)
      case EvDecom(t) => (exit(configureTimeout(w, t), Decom), true, None)
      case EvGraceful => (exit(w, Graceful), true, None)
      case EvImmediately => (exit(w, Immediately), true, None)
      case _ => (w, false, None)
    }
  }

  private def record(
      w: World,
      kind: String,
      id: Long,
      version: Int,
      episode: Int): (World, Seq[Violation]) = {
    val m = Msg(kind, id, version, episode, w.recommissioned)
    val vs = scala.collection.mutable.ArrayBuffer[Violation]()
    w.msgs.foreach { o =>
      // I17: a DTI report sorts below every heartbeat sent after its episode's Recommission.
      def i17(r: Msg, h: Msg): Unit =
        if (r.kind == "reportDTI" && h.kind == "heartbeat" && h.afterRecommissions.contains(
            r.episode) &&
          r.id > h.id) {
          vs += Violation(
            "I17",
            s"DTI report id ${r.id} > heartbeat id ${h.id} sent after Recommission")
        }
      i17(o, m)
      i17(m, o)
      // I18: a message reporting a later state has a higher call id.
      if (m.version > o.version && m.id < o.id || o.version > m.version && o.id < m.id) {
        vs += Violation(
          "I18",
          s"${o.kind}(id=${o.id}, v=${o.version}) vs ${m.kind}(id=${m.id}, v=${m.version})")
      }
    }
    (w.copy(msgs = w.msgs :+ m), vs.toSeq)
  }

  // ---- ShutdownHookManager deadline for the running entry ----
  private def deadline(w: World, e: Entry): Long = v.shmWait match {
    case LiveNotify => e.startAt + effTimeout(e)
    case _ => e.startAt + e.captured
  }

  private def timeoutFor(w: World, m: Mode): Long = m match {
    case Decom => w.decomTimeout
    case _ => env.gracefulTimeout
  }

  // claimShutdownExit, WorkerStatusManager.scala
  private def claim(w: World): (World, Mode) = {
    if (!exitStates.contains(w.st)) {
      if (w.exitType == Graceful) (transitionState(w, InGraceful), Graceful)
      else {
        val w2 = w.copy(exitType = Immediately)
        (transitionState(w2, InExit), Immediately)
      }
    } else (w, w.exitType)
  }

  // ---- steps ----
  /**
   * Maximal progress: steps without a timer take no time, so the clock only moves when no such
   * step is enabled. External events (signal, SIGTERM, SIGKILL, REST, API calls, a direct stop) can
   * still land at any instant. Delays come from the latency parameters, not from the scheduler.
   */
  def steps(w: World): Out = {
    if (w.halted) return Nil
    val external =
      envSteps(w) ++ restSteps(w) ++ (if (w.extStopPc == "ms0") extStopSteps(w) else Nil)
    val urgent = urgentSteps(w)
    external ++ (if (urgent.nonEmpty) urgent else tick(w))
  }

  private def urgentSteps(w: World): Out = {
    val out = scala.collection.mutable.ArrayBuffer[(String, World, Seq[Violation])]()
    out ++= initSteps(w)
    out ++= extSteps(w)
    out ++= rptSteps(w)
    out ++= hbSteps(w)
    out ++= chkSteps(w)
    out ++= closerSteps(w)
    out ++= shmSteps(w)
    out ++= hookSteps(w)
    out ++= otherHookSteps(w)
    if (w.extStopPc != "ms0") out ++= extStopSteps(w)
    out.toSeq
  }

  // Worker.createDecommissionSignalMonitor, Worker.scala
  private def initSteps(w: World): Out = w.initPc match {
    case "init0" if v.validateIntervalFirst =>
      one(
        "init: interval invalid, fail before building the checker",
        w.copy(initPc = "done", halted = true))
    case "init0" =>
      one("init: build checker", w.copy(initPc = "init1"))
    case "init1" =>
      // The monitor field is never assigned, so no stop() can reach the built checker.
      one(
        "init: interval invalid, worker start fails",
        w.copy(initPc = "done", halted = true),
        Violation("I9", "checker built, then startup failed with nothing to close it"))
    case _ => Nil
  }

  private def envSteps(w: World): Out = {
    val out = scala.collection.mutable.ArrayBuffer[(String, World, Seq[Violation])]()
    if (w.signalPc == "off") {
      out ++= one("env: decommission signal appears", w.copy(signalOn = true, signalPc = "done"))
    }
    if (w.sigtermPc == "pending" && (!env.restBeforeSigterm || w.rests.forall(_ == "done"))) {
      out ++= one(
        "env: SIGTERM",
        w.copy(jvmShutdown = true, sigtermAt = w.clock, sigtermPc = "done"))
    }
    env.sigkillAfter.foreach { grace =>
      if (w.sigtermAt >= 0 && w.clock >= w.sigtermAt + grace) {
        val vs =
          if (w.hook.pc == "d5" && w.clock < w.hook.drainEnd) {
            Seq(Violation("I19", "SIGKILL after the pod grace period ends the decommission drain"))
          } else Nil
        out ++= Seq(("env: SIGKILL", w.copy(halted = true), vs ++ haltChecks(w)))
      }
    }
    env.apiSetOtherTimeoutUs.foreach { t =>
      if (!w.apiDone) {
        val entries =
          w.entries.map(e => if (e.name == "other") e.copy(timeoutUs = t, registeredUs = t) else e)
        out ++= one(s"api: setTimeout(other, ${t}us)", w.copy(entries = entries, apiDone = true))
      }
    }
    out.toSeq
  }

  // REST exit, Worker.scala. The response always says "triggered".
  private def restSteps(w: World): Out = w.rests.indices.flatMap { i =>
    if (w.rests(i) == "pending" && lockFree(w, s"rest$i")) {
      val (w2, accepted, _) = transition(w, env.rests(i).ev)
      val vs =
        if (!accepted)
          Seq(Violation("I3-REST", s"REST ${env.rests(i).ev} answered triggered but was dropped"))
        else Nil
      Seq((s"rest$i: ${env.rests(i).ev}", w2.copy(rests = w2.rests.updated(i, "done")), vs))
    } else Nil
  }

  // worker-exit-thread, WorkerStatusManager.scala
  private def extSteps(w: World): Out = w.extWakes.indices.flatMap { i =>
    if (w.clock >= w.extWakes(i)) {
      Seq((
        s"exit thread $i: System.exit",
        w.copy(jvmShutdown = true, extWakes = w.extWakes.patch(i, Nil, 1)),
        Nil))
    } else Nil
  }

  // worker-decommission-reporter, WorkerStatusManager.scala
  private def rptSteps(w: World): Out =
    if (w.rptPending > 0) {
      val (w2, id) = drawId(w)
      val (w3, vs) = record(w2, "reportDecom", id, w.version, w.episode)
      one("reporter: ReportWorkerDecommission", w3.copy(rptPending = w.rptPending - 1), vs: _*)
    } else Nil

  // Heartbeat thread, Worker.scala, WorkerStatusManager.doTransition
  private def hbSteps(w: World): Out = {
    val hb = w.hb
    hb.pc match {
      case "b0" if hb.left > 0 && w.clock >= hb.nextAt && lockFree(w, "hb") =>
        one("hb: checkIfNeedTransitionStatus", checkIfNeed(w).copy(hb = hb.copy(pc = "b1")))
      case "b1" => // reads currentWorkerStatus for the message
        one("hb: read status", w.copy(hb = hb.copy(pc = "b1b", statusVersion = w.version)))
      case "b1b" => // askSync draws the call id, MasterClient.java
        val (w2, id) = drawId(w)
        val (w3, vs) = record(w2, "heartbeat", id, hb.statusVersion, w.episode)
        one("hb: send heartbeat", w3.copy(hb = hb.copy(pc = "b2")), vs: _*)
      case "b2" if lockFree(w, "hb") =>
        val ev = if (hb.evIdx < env.masterEvents.size) Some(env.masterEvents(hb.evIdx)) else None
        val hb2 = hb.copy(evIdx = hb.evIdx + (if (ev.isDefined) 1 else 0))
        ev match {
          case None =>
            one(
              "hb: reply without event",
              w.copy(hb =
                hb2.copy(pc = "b0", left = hb.left - 1, nextAt = w.clock + env.hbInterval)))
          case Some(e) =>
            val (w2, _, reqId) = transition(w, e)
            reqId match {
              case Some(id) =>
                val lock = if (v.reportUnderLock) Some("hb") else w2.lockOwner
                one(
                  s"hb: apply $e",
                  w2.copy(
                    lockOwner = lock,
                    hb = hb2.copy(pc = "b3", reportId = id, reportVersion = w2.version)))
              case None =>
                one(
                  s"hb: apply $e",
                  w2.copy(hb =
                    hb2.copy(pc = "b0", left = hb.left - 1, nextAt = w.clock + env.hbInterval)))
            }
        }
      case "b3" =>
        val (w2, id) = if (hb.reportId >= 0) (w, hb.reportId) else drawId(w)
        val (w3, vs) = record(w2, "reportDTI", id, hb.reportVersion, w.episode)
        one(
          "hb: send DTI report",
          w3.copy(hb = hb.copy(pc = "b4", rpcEnd = w.clock + env.hbRpcLatency)),
          vs: _*)
      case "b4" if w.clock >= hb.rpcEnd =>
        val w2 = if (w.lockOwner.contains("hb")) w.copy(lockOwner = None) else w
        one("hb: DTI report returns", w2.copy(hb = hb.copy(pc = "b5")))
      case "b5" if lockFree(w, "hb") =>
        one(
          "hb: checkIfNeedTransitionStatus",
          checkIfNeed(w).copy(hb =
            hb.copy(pc = "b0", left = hb.left - 1, nextAt = w.clock + env.hbInterval)))
      case _ => Nil
    }
  }

  // Signal checker thread, DecommissionSignalMonitor.checkOnce, DecommissionSignalMonitor.scala
  private def chkSteps(w: World): Out = {
    val c = w.chk
    val m = w.mon
    c.pc match {
      case "idle" if m.started && !m.schedShut && c.pollsLeft > 0 && w.clock >= c.nextAt =>
        val vs = callViolations(w, "shouldDecommission")
        one(
          "chk: call shouldDecommission",
          w.copy(chk =
            c.copy(pc = "call", callEnd = w.clock + env.checkLatency, pollsLeft = c.pollsLeft - 1)),
          vs: _*)
      case "call" if w.clock >= c.callEnd || (c.interrupted && !env.checkIgnoresInterrupt) =>
        val signaled = !(c.interrupted && !env.checkIgnoresInterrupt) && w.signalOn
        one(
          s"chk: check returns $signaled",
          w.copy(chk = c.copy(pc = if (signaled) "post+" else "post-")))
      case "post-" =>
        one(
          "chk: no signal",
          w.copy(chk =
            c.copy(pc = if (m.schedShut) "dead" else "idle", nextAt = w.clock + env.pollInterval)))
      case "post+" if v.dropSignalAfterStop && m.stopped =>
        one(
          "chk: signal after stop, dropped",
          w.copy(chk =
            c.copy(pc = if (m.schedShut) "dead" else "idle", nextAt = w.clock + env.pollInterval)))
      case "post+" if v.triggerUnderLock =>
        // triggerLock.synchronized { if (!stopped) trigger }. stop() sets stopped under the same
        // lock, so it can't land in between.
        if (!lockFree(w, "chk")) Nil
        else if (m.stopped) {
          one(
            "chk: signal after stop, dropped",
            w.copy(chk = c.copy(
              pc = if (m.schedShut) "dead" else "idle",
              nextAt = w.clock + env.pollInterval)))
        } else {
          val (w2, accepted, _) = transition(w, EvDecom(None))
          val w3 = w2.copy(
            chk = c.copy(pc = "fin", accepted = accepted),
            mon = w2.mon.copy(triggered = accepted))
          one("chk: under triggerLock, doTransition(Decommission), triggered = accepted", w3)
        }
      case "post+" =>
        // `if (signaled && stopped)` and the trigger are separate steps.
        one("chk: stopped is false, trigger", w.copy(chk = c.copy(pc = "trig")))
      case "trig" if lockFree(w, "chk") =>
        // Before H2: exit("DECOMMISSION")
        val (w2, accepted, _) = transition(w, EvDecom(None))
        val vs =
          if (accepted && m.stopped)
            Seq(Violation("I13", "checker exit accepted after monitor.stop began"))
          else Nil
        if (v.attributionByReturn) {
          val w3 = w2.copy(
            chk = c.copy(pc = "fin", accepted = accepted),
            mon = w2.mon.copy(triggered = accepted))
          Seq(("chk: exit(DECOMMISSION), triggered = accepted", w3, vs))
        } else {
          Seq((
            "chk: exit(DECOMMISSION)",
            w2.copy(chk = c.copy(pc = "read", accepted = accepted)),
            vs))
        }
      case "read" =>
        // Before H2 the callback read exitEventType after the lock was released.
        val triggered = w.exitType == Decom
        val vs =
          if (triggered && !c.accepted) Seq(Violation(
            "I3",
            "checker reports Self-decommission triggered for a decommission it didn't start"))
          else Nil
        val next = if (v.reasonAfterTrigger) "reason" else "fin"
        Seq((
          "chk: read exitEventType",
          w.copy(chk = c.copy(pc = next), mon = w.mon.copy(triggered = triggered)),
          vs))
      case "reason" =>
        one(
          "chk: getReason for the log",
          w.copy(chk = c.copy(pc = "fin")),
          callViolations(w, "getReason"): _*)
      case "fin" =>
        one(
          "chk: scheduler.shutdown",
          w.copy(chk = c.copy(pc = "dead"), mon = m.copy(schedShut = true)))
      case _ => Nil
    }
  }

  private def callViolations(w: World, call: String): Seq[Violation] = {
    val a =
      if (w.mon.closing || w.mon.closed) Seq(Violation("I10", s"$call after close started"))
      else Nil
    val b =
      if (w.mon.stopped && call == "shouldDecommission")
        Seq(Violation("I11", "check started after stop set stopped"))
      else Nil
    a ++ b
  }

  private def chkActive(c: Chk): Boolean =
    Set("call", "post+", "post-", "trig", "read", "reason", "fin").contains(c.pc)

  private def closerSteps(w: World): Out =
    if (w.mon.closing && w.clock >= w.mon.closeEnd) {
      one("closer: close returns", w.copy(mon = w.mon.copy(closing = false, closed = true)))
    } else Nil

  /**
   * DecommissionSignalMonitor.stop, DecommissionSignalMonitor.scala, run by `who` with its
   * program counter `pc`. Returns the next pc and world, or None when stop() returned.
   */
  private def monStop(
      w: World,
      who: String,
      pc: String): Seq[(String, World, Seq[Violation], String)] = {
    val m = w.mon
    // stop() holds lifecycleLock: a second caller waits for the first to finish.
    def release(x: World): World = x.copy(mon = x.mon.copy(stopOwner = None))
    pc match {
      case "ms0" if m.stopOwner.exists(_ != who) => Nil
      case "ms0" if m.stopped || !m.constructed => Seq((s"$who: monitor.stop no-op", w, Nil, "ret"))
      case "ms0" =>
        Seq((
          s"$who: stopped = true",
          w.copy(mon = m.copy(stopped = true, stopStart = w.clock, stopOwner = Some(who))),
          Nil,
          "ms1"))
      case "ms1" =>
        val c = if (w.chk.pc == "call") w.chk.copy(interrupted = true) else w.chk
        val m2 = m.copy(schedShut = true, awaitDeadline = w.clock + env.stopTimeout)
        val c2 = if (c.pc == "idle") c.copy(pc = "dead") else c
        Seq((s"$who: scheduler.shutdownNow", w.copy(mon = m2, chk = c2), Nil, "ms2"))
      case "ms2" if !chkActive(w.chk) || w.clock >= m.awaitDeadline =>
        Seq((s"$who: awaitTermination returns", w, Nil, "ms3"))
      case "ms3" =>
        val overlap =
          if (w.chk.pc == "call") Seq(Violation("I12", "close() starts while a check is in flight"))
          else Nil
        val m2 = m.copy(
          closing = true,
          closeEnd = if (env.closeLatency >= Never) Never else w.clock + env.closeLatency,
          joinDeadline = w.clock + env.stopTimeout)
        if (v.boundedClose) Seq((s"$who: start closer thread", w.copy(mon = m2), overlap, "ms4"))
        else if (env.closeThrows) {
          // Before 0d3ca52f9 a LinkageError from close() escaped stop() and skipped the rest of it.
          Seq((
            s"$who: close() throws LinkageError",
            release(w.copy(mon = m2.copy(closing = false, closed = true))),
            overlap :+ Violation("I14", "close() threw out of monitor.stop"),
            "abort"))
        } else Seq((s"$who: close() inline", w.copy(mon = m2), overlap, "ms5"))
      case "ms4" if m.closed || w.clock >= m.joinDeadline =>
        val vs =
          if (w.clock - m.stopStart > 2 * env.stopTimeout)
            Seq(Violation("I14", "monitor.stop exceeded its bound"))
          else Nil
        Seq((s"$who: closer join returns", release(w), vs, "ret"))
      case "ms5" if m.closed =>
        val vs =
          if (w.clock - m.stopStart > 2 * env.stopTimeout)
            Seq(Violation("I14", "monitor.stop exceeded its bound"))
          else Nil
        Seq((s"$who: close() returns", release(w), vs, "ret"))
      case _ => Nil
    }
  }

  // A stop() with no claim first, as in tests and MiniCluster.
  private def extStopSteps(w: World): Out =
    if (w.extStopPc != "done") {
      monStop(w, "external stop", w.extStopPc).map { case (l, w2, vs, next) =>
        (l, w2.copy(extStopPc = if (next == "ret" || next == "abort") "done" else next), vs)
      }
    } else Nil

  // ---- ShutdownHookManager, ShutdownHookManager.java ----
  private def shmSteps(w: World): Out = w.shmPc match {
    case "idle" if w.jvmShutdown =>
      one("jvm: shutdown starts", w.copy(shmPc = "submit", shmIdx = 0))
    case "submit" if w.shmIdx >= w.entries.size =>
      one(
        "jvm: all hooks done, drain executor",
        w.copy(shmPc = "drain", shmHaltAt = w.clock + env.gracefulTimeout))
    case "submit" =>
      val e = w.entries(w.shmIdx)
      if (e.name == "worker" && v.shmWait == ClaimAtSubmit) {
        if (!lockFree(w, "jvm")) Nil
        else {
          val (w2, mode) = claim(w)
          val t = timeoutFor(w2, mode)
          val e2 = e.copy(startAt = w.clock, captured = t)
          one(
            s"jvm: claim $mode and submit worker hook with ${t}us",
            w2.copy(
              shmPc = "wait",
              entries = w2.entries.updated(w.shmIdx, e2),
              hook = w2.hook.copy(mode = Some(mode))))
        }
      } else {
        val e2 = e.copy(startAt = w.clock, captured = effTimeout(e))
        val vs =
          if (effTimeout(e) != e.timeoutUs)
            Seq(Violation("I6", s"${e.name} timeout ${e.timeoutUs}us waited as ${effTimeout(e)}us"))
          else Nil
        one(
          s"jvm: submit ${e.name}",
          w.copy(shmPc = "wait", entries = w.entries.updated(w.shmIdx, e2)),
          vs: _*)
      }
    case "wait" =>
      val e = w.entries(w.shmIdx)
      if (e.finished) {
        one(s"jvm: ${e.name} finished", w.copy(shmPc = "submit", shmIdx = w.shmIdx + 1))
      } else if (v.shmWait == RereadAtDeadline && w.clock >= e.startAt + e.captured &&
        e.startAt + effTimeout(e) > w.clock) {
        one(
          s"jvm: ${e.name} deadline, re-read timeout",
          w.copy(entries = w.entries.updated(w.shmIdx, e.copy(captured = effTimeout(e)))))
      } else if (w.clock >= deadline(w, e)) {
        val vs = scala.collection.mutable.ArrayBuffer[Violation]()
        var w2 = w.copy(
          shmPc = "submit",
          shmIdx = w.shmIdx + 1,
          entries = w.entries.updated(w.shmIdx, e.copy(cancelled = true)))
        if (e.name == "worker") {
          if (w.hook.pc == "start" && !lockFree(w, "hook")) {
            vs += Violation("I15", "hook still blocked on the status lock at its deadline")
          }
          if (w.hook.pc == "d5" && w.clock < w.hook.drainEnd) {
            vs += Violation("I8", "SHM interrupts the drain before its own budget ends")
          }
          if (w.hook.pc != "notStarted") w2 = w2.copy(hook = w2.hook.copy(interrupted = true))
          else w2 = w2.copy(hook = w2.hook.copy(pc = "dead"))
        }
        Seq((s"jvm: ${e.name} timed out, cancel", w2, vs.toSeq))
      } else Nil
    case "drain" if w.execRunning.isEmpty || w.clock >= w.shmHaltAt =>
      Seq(("jvm: halt", w.copy(halted = true), haltChecks(w)))
    case _ => Nil
  }

  private def haltChecks(w: World): Seq[Violation] = {
    val i9 =
      if (env.checker != NoOpChecker && w.mon.constructed && !w.mon.closing && !w.mon.closed) {
        Seq(Violation("I9", "JVM halts and the checker was never closed"))
      } else Nil
    i9 ++ stuckStop(w)
  }

  private def stuckStop(w: World): Seq[Violation] =
    if ((w.hook.pc == "ms5" || w.extStopPc == "ms5") && w.clock - w.mon.stopStart > 2 * env.stopTimeout) {
      Seq(Violation("I14", "monitor.stop still blocked in close()"))
    } else Nil

  // The single SHM executor thread picks the next submitted entry when it is free.
  private def execPick(w: World, name: String): Boolean = {
    val i = w.entries.indexWhere(_.name == name)
    val e = w.entries(i)
    w.execRunning.isEmpty && e.startAt >= 0 && !e.started && !e.cancelled &&
    w.entries.take(i).forall(p => p.startAt < 0 || p.finished || p.cancelled) && w.shmIdx >= i
  }

  private def otherHookSteps(w: World): Out = env.otherHook match {
    case Some(o) =>
      val i = w.entries.indexWhere(_.name == "other")
      val e = w.entries(i)
      if (execPick(w, "other")) {
        one(
          "other hook: starts",
          w.copy(
            execRunning = Some("other"),
            otherEnd = w.clock + o.durationUs,
            entries = w.entries.updated(i, e.copy(started = true))))
      } else if (w.execRunning.contains("other") && (w.clock >= w.otherEnd || e.cancelled)) {
        val vs =
          if (e.timeoutUs != e.registeredUs) Seq(Violation(
            "I7",
            s"other hook ran with timeout ${e.timeoutUs}us, registered ${e.registeredUs}us"))
          else Nil
        one(
          "other hook: returns",
          w.copy(execRunning = None, entries = w.entries.updated(i, e.copy(finished = true))),
          vs: _*)
      } else Nil
    case None => Nil
  }

  private def setHook(w: World, h: Hook): World = w.copy(hook = h)

  private def interruptible(w: World, label: String, readyWhen: Boolean, next: World): Out = {
    val h = w.hook
    if (h.interrupted) one(s"hook: interrupted in $label", setHook(w, h.copy(pc = "finally")))
    else if (readyWhen) one(s"hook: $label done", next)
    else Nil
  }

  // Worker.runShutdownHook, Worker.scala, and the three bodies.
  private def hookSteps(w: World): Out = {
    val h = w.hook
    val i = w.entries.indexWhere(_.name == "worker")
    h.pc match {
      case "notStarted" if execPick(w, "worker") =>
        one(
          "hook: starts",
          w.copy(
            execRunning = Some("worker"),
            entries = w.entries.updated(i, w.entries(i).copy(started = true)),
            hook = h.copy(pc = "start")))
      case "start" if v.shmWait == ClaimAtSubmit =>
        one(s"hook: mode ${h.mode.get} from submit", setHook(w, h.copy(pc = "body")))
      case "start" if !v.claimUnderLock =>
        // Before claimShutdownExit the hook read exitEventType without the lock.
        one(
          s"hook: read exitEventType ${w.exitType}",
          setHook(w, h.copy(pc = "body", mode = Some(w.exitType))))
      case "start" if lockFree(w, "hook") =>
        val (w2, mode) = claim(w)
        one(
          s"hook: claimShutdownExit -> $mode",
          setHook(w2, h.copy(pc = "body", mode = Some(mode))))
      case "body" if lockFree(w, "hook") =>
        val (target, rpc) = h.mode.get match {
          case Graceful => (InGraceful, "unavailable")
          case Decom => (InDecom, "reportDecom")
          case Immediately => (InExit, "workerLost")
        }
        // The `if (state != target)` guard, then transitionState and shutdown = true.
        val w2 = (if (w.st != target) transitionState(w, target) else w).copy(shutdownFlag = true)
        val (w3, id) = drawId(w2)
        val (w4, vs) = record(w3, rpc, id, w2.version, w2.episode)
        one(
          s"hook: ${h.mode.get} body, send $rpc",
          setHook(w4, h.copy(pc = "rpc", rpcEnd = w.clock + env.hookRpcLatency, bodyAt = w.clock)),
          vs: _*)
      case "rpc" =>
        val next =
          if (h.mode.contains(Decom)) {
            // Drain loop: before H2 it sleeps n times, n the first with n*i + i >= D.
            val i = env.drainInterval
            val n =
              if (v.drainToEntryDeadline) {
                // while (!empty && now + interval < deadline) sleep, with the deadline taken on
                // entry to decommissionWorker, before the RPC.
                val remaining = h.bodyAt + w.decomTimeout - w.clock
                if (remaining <= 0) 0L else math.max(0L, (remaining + i - 1) / i - 1)
              } else math.max(0L, (w.decomTimeout + i - 1) / i - 1)
            setHook(w, h.copy(pc = "d5", drainEnd = w.clock + n * i))
          } else setHook(w, h.copy(pc = "toExit"))
        interruptible(w, "master RPC", w.clock >= h.rpcEnd, next)
      case "d5" =>
        val drained = env.shufflesDrainAt.exists(w.clock >= _)
        interruptible(
          w,
          "drain",
          w.clock >= h.drainEnd || drained,
          setHook(w, h.copy(pc = "toExit")))
      case "toExit" if lockFree(w, "hook") =>
        val kind = if (!v.claimUnderLock) Some(w.exitType) else h.mode
        one(
          "hook: -> Exit, stop()",
          setHook(transitionState(w, Exit), h.copy(pc = "ms0", stopKind = kind, ret = "stopRest")))
      case "stopRest" =>
        one("hook: rest of Worker.stop", setHook(w, h.copy(pc = "finally")))
      case "finally" if v.cleanupInFinally =>
        one("hook: finally", setHook(w, h.copy(pc = "ms0", ret = "done")))
      case "finally" =>
        one("hook: returns", setHook(w, h.copy(pc = "done")))
      case "done" =>
        val e = w.entries(i)
        one(
          "hook: finished",
          w.copy(
            execRunning = None,
            entries = w.entries.updated(i, e.copy(finished = true)),
            hook = h.copy(pc = "gone")))
      case pc if pc.startsWith("ms") =>
        monStop(w, "hook", pc).map { case (l, w2, vs, next) =>
          val pc2 = next match {
            case "ret" => h.ret
            case "abort" => "finally" // the exception leaves stop() and lands in the hook's finally
            case other => other
          }
          val ret2 = if (next == "abort" && h.ret == "stopRest") "done" else h.ret
          (
            l,
            w2.copy(hook = w2.hook.copy(
              pc = if (pc2 == "finally" && !v.cleanupInFinally) "done" else pc2,
              ret = ret2)),
            vs)
        }
      case _ => Nil
    }
  }

  // ---- time ----
  private def timers(w: World): Seq[Long] = {
    val b = scala.collection.mutable.ArrayBuffer[Long]()
    b ++= w.extWakes
    if (w.hook.pc == "rpc") b += w.hook.rpcEnd
    if (w.hook.pc == "d5") { b += w.hook.drainEnd; env.shufflesDrainAt.foreach(b += _) }
    if (w.hb.pc == "b4") b += w.hb.rpcEnd
    if (w.chk.pc == "call") b += w.chk.callEnd
    if (w.chk.pc == "idle" && w.mon.started && !w.mon.schedShut && w.chk.pollsLeft > 0)
      b += w.chk.nextAt
    if (w.hb.pc == "b0" && w.hb.left > 0) b += w.hb.nextAt
    if (w.hook.pc == "ms2" || w.extStopPc == "ms2") b += w.mon.awaitDeadline
    if (w.hook.pc == "ms4" || w.extStopPc == "ms4") b += w.mon.joinDeadline
    if (w.mon.closing) b += w.mon.closeEnd
    if (w.shmPc == "wait") {
      val e = w.entries(w.shmIdx)
      b += deadline(w, e)
      if (v.shmWait == RereadAtDeadline) b += e.startAt + e.captured
    }
    if (w.shmPc == "drain") b += w.shmHaltAt
    if (w.execRunning.contains("other")) b += w.otherEnd
    env.sigkillAfter.foreach(g => if (w.sigtermAt >= 0) b += w.sigtermAt + g)
    b.filter(t => t > w.clock && t < Never).toSeq
  }

  private def tick(w: World): Out = {
    val ts = timers(w)
    if (ts.isEmpty) Nil
    else {
      val t = ts.min
      one(s"time -> ${t / 1000}ms", w.copy(clock = t))
    }
  }

  // ---- invariants checked after every step ----
  def stateInvariants(w: World): Seq[Violation] = {
    val vs = scala.collection.mutable.ArrayBuffer[Violation]()
    // I1: the hook's mode, the worker's exit state and the stop kind agree.
    w.hook.mode.foreach { m =>
      if (w.hook.pc != "start" && w.hook.pc != "notStarted") {
        modeOf(w.st).foreach { sm =>
          if (sm != m) vs += Violation("I1", s"hook runs $m while the worker is ${w.st}")
        }
      }
      w.hook.stopKind.foreach { k =>
        if (k != m) vs += Violation("I1", s"hook ran $m but stopped as $k")
      }
    }
    // I2: the exit decision doesn't change once made.
    w.firstExitType.foreach { f =>
      if (exitStates.contains(w.st) && w.exitType != f)
        vs += Violation("I2", s"exit type changed from $f to ${w.exitType}")
    }
    if (w.acceptedExits > 1) vs += Violation("I2", "a second exit was accepted")
    // I4: writes are refused while draining.
    if (Set[St](InDTI, Idle, InDecom).contains(w.st) && !w.shutdownFlag) {
      vs += Violation("I4", s"${w.st} with shutdown = false")
    }
    // I5: SHM's deadline for the worker hook matches the claimed mode.
    if (w.shmPc == "wait" && w.entries(w.shmIdx).name == "worker") {
      val e = w.entries(w.shmIdx)
      w.hook.mode.foreach { m =>
        if (w.hook.pc != "start") {
          val expected = e.startAt + timeoutFor(w, m)
          val actual = deadline(w, e)
          if (actual != expected) {
            vs += Violation(
              "I5",
              s"hook runs $m with deadline ${(actual - e.startAt) / 1000}ms, mode needs ${(expected - e.startAt) / 1000}ms")
          }
        }
      }
    }
    // I7: the worker's decommission leaves other hooks' timeouts alone.
    w.entries.foreach { e =>
      if (e.name != "worker" && e.timeoutUs != e.registeredUs) {
        vs += Violation("I7", s"${e.name} timeout changed to ${e.timeoutUs / 1000}ms by the worker")
      }
    }
    vs.toSeq
  }

  /** Checks at a terminal world, when nothing can move. */
  def terminalInvariants(w: World): Seq[Violation] = {
    val vs = scala.collection.mutable.ArrayBuffer[Violation]()
    if (w.hook.pc == "ms5" || w.extStopPc == "ms5")
      vs += Violation("I14", "monitor.stop never returns, close() blocks")
    // I16: a signal seen by a running monitor is acted on unless another exit came first.
    if (w.signalOn && w.mon.constructed && !w.mon.stopped && w.acceptedExits == 0 && !w.jvmShutdown && w.chk.pollsLeft > 0) {
      vs += Violation("I16", "signal present, worker running, monitor never polled it")
    }
    if (w.signalOn && w.acceptedExits == 0 && !w.jvmShutdown && env.checker == NoOpSubclassChecker && !w.mon.started) {
      vs += Violation("I16", "NoOp subclass that overrides shouldDecommission is never polled")
    }
    vs.toSeq
  }
}
