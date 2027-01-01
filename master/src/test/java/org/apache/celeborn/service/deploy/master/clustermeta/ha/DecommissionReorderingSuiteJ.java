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

package org.apache.celeborn.service.deploy.master.clustermeta.ha;

import static org.mockito.ArgumentMatchers.any;

import java.io.File;
import java.io.FileOutputStream;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.client.MasterClient;
import org.apache.celeborn.common.meta.DiskInfo;
import org.apache.celeborn.common.meta.WorkerEventInfo;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.meta.WorkerStatus;
import org.apache.celeborn.common.network.CelebornRackResolver;
import org.apache.celeborn.common.protocol.PbMetaRequest;
import org.apache.celeborn.common.protocol.PbSnapshotMetaInfo;
import org.apache.celeborn.common.protocol.PbWorkerEventInfo;
import org.apache.celeborn.common.protocol.PbWorkerStatus;
import org.apache.celeborn.common.protocol.WorkerEventType;
import org.apache.celeborn.common.rpc.RpcEnv;
import org.apache.celeborn.service.deploy.master.ApplicationMetricsSource;
import org.apache.celeborn.service.deploy.master.clustermeta.MetaUtil;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos;
import org.apache.celeborn.service.deploy.master.clustermeta.SingleMasterMetaManager;

/**
 * Reordering harness for a worker's decommission membership on the master, run against the real
 * meta managers (single master, HA with a synchronous mocked Raft log, HA with the heartbeat
 * aggregator).
 *
 * <p>A model worker (heartbeat thread that builds a status and sends it later, blocking
 * DecommissionThenIdle report, reporter thread for a one-way drain, restarts, re-registration)
 * talks over a network that can delay, duplicate and drop replies. It follows WorkerStatusManager's
 * event generation rules. After every step the harness checks, on every replica:
 *
 * <ul>
 *   <li>I1 no stale clear: if the latest applied worker message is in drain run D and a report from
 *       D sent since the last registration was applied, the worker is a member.
 *   <li>I2 no stale add: if the latest applied worker message is Normal, the worker is not a
 *       member.
 *   <li>I3 replicas that applied the same log prefix agree on membership and pending event type.
 *   <li>I4 after a fault-free tail the worker reached the admin's intent, and the master agrees.
 * </ul>
 *
 * "Latest" is by ground truth, the worker's own transition order across restarts. Results are
 * written to target/decommission-reordering-report.txt.
 */
public class DecommissionReorderingSuiteJ {

  private static final String HOST = "host1";
  private static final WorkerInfo W = new WorkerInfo(HOST, 1, 2, 3, 4);
  // A worker without a registration ID, so a restarted process's late messages still reach the
  // master and only the decommission fence stands between them and the new registration.
  private static final String REGISTRATION_ID = "";
  // Sized for CI. Run deeper with -Dreordering.depth=3 -Dreordering.walks=600.
  private static final int DEPTH = Integer.getInteger("reordering.depth", 2);
  private static final int WALKS = Integer.getInteger("reordering.walks", 50);
  private static final int WALK_LENGTH = Integer.getInteger("reordering.walkLength", 28);
  private static final long SEED = Long.getLong("reordering.seed", 20261212L);
  private static final RpcEnv RPC_ENV = Mockito.mock(RpcEnv.class);
  // Each resolver starts a refresher thread. Exploration builds thousands of masters, so share one.
  private static final CelebornRackResolver RACK_RESOLVER =
      new CelebornRackResolver(new CelebornConf());

  private static final Map<String, Report> REPORTS = new TreeMap<>();

  // ---------------------------------------------------------------------------------------------
  // Worker, messages, network
  // ---------------------------------------------------------------------------------------------

  enum WState {
    NORMAL(PbWorkerStatus.State.Normal),
    DTI(PbWorkerStatus.State.InDecommissionThenIdle),
    IDLE(PbWorkerStatus.State.Idle),
    DECOM(PbWorkerStatus.State.InDecommission);

    final PbWorkerStatus.State pb;

    WState(PbWorkerStatus.State pb) {
      this.pb = pb;
    }
  }

  enum Ev {
    NONE(WorkerEventType.None),
    DTI(WorkerEventType.DecommissionThenIdle),
    RECOM(WorkerEventType.Recommission);

    final WorkerEventType type;

    Ev(WorkerEventType type) {
      this.type = type;
    }

    static Ev of(WorkerEventInfo info) {
      if (info == null) {
        return null;
      }
      for (Ev ev : values()) {
        if (ev.type == info.getEventType()) {
          return ev;
        }
      }
      throw new IllegalStateException("Unexpected event " + info.getEventType());
    }
  }

  enum Kind {
    HB,
    REPORT,
    REGISTER
  }

  /** One logical worker call. Its copies share the request id. */
  static final class Msg {
    final int id;
    final String label;
    final Kind kind;
    final int inc;
    final long pos;
    final WState state;
    final int run;
    final String requestId;
    // The worker's event generation echo when the message was built.
    final long gen;
    int sent;
    boolean done;

    Msg(int id, String label, Kind kind, int inc, long pos, WState state, int run, long gen) {
      this.id = id;
      this.label = label;
      this.kind = kind;
      this.inc = inc;
      this.pos = pos;
      this.state = state;
      this.run = run;
      this.requestId = MasterClient.encodeRequestId(UUID.randomUUID().toString(), id);
      this.gen = gen;
    }

    @Override
    public String toString() {
      return label + "(" + kind + " " + state + " inc" + inc + " echo" + gen + ")";
    }
  }

  static final class Reply {
    final boolean registered;
    final Ev event;
    final long gen;

    Reply(boolean registered, Ev event, long gen) {
      this.registered = registered;
      this.event = event;
      this.gen = gen;
    }
  }

  static final class Limits {
    int maxAdmin = 2;
    int maxHb = 5;
    int maxSends = 2;
    boolean rest = true;
    boolean restart = true;
    boolean expire = true;
    boolean leader = true;
    boolean loseReplies = true;
    String profile = "";

    Limits copy() {
      Limits c = new Limits();
      c.maxAdmin = maxAdmin;
      c.maxHb = maxHb;
      c.maxSends = maxSends;
      c.rest = rest;
      c.restart = restart;
      c.expire = expire;
      c.leader = leader;
      c.loseReplies = loseReplies;
      c.profile = profile;
      return c;
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Master adapters
  // ---------------------------------------------------------------------------------------------

  interface Master {
    int replicas();

    boolean batching();

    Reply heartbeat(Msg msg, boolean legacyWorker);

    void report(Msg msg, boolean legacyWorker);

    /** Returns the generation the registration reply carries. */
    long register(Msg msg);

    void lost();

    void admin(Ev ev, boolean legacy);

    void flush();

    /** Applies the next log entry on follower r. Returns false if it is caught up. */
    boolean applyNext(int r);

    void leaderChange();

    int leader();

    /** Follower r installs the leader's snapshot, optionally in the format before generations. */
    void installSnapshot(int r, boolean oldFormat);

    void setGeneration(boolean enabled);

    boolean member(int r);

    Ev event(int r);

    boolean available(int r);

    Set<Integer> applied(int r);

    List<String> agreementViolations();

    void close();
  }

  /** Records per log index what the first replica to apply it saw, to check I3. */
  static final class Agreement {
    final Map<Integer, String> seen = new HashMap<>();
    final List<String> violations = new ArrayList<>();

    void check(int index, int replica, boolean member, Ev event) {
      String sig = "member=" + member + " event=" + event;
      String first = seen.putIfAbsent(index, sig);
      if (first != null && !first.equals(sig)) {
        violations.add(
            "index " + index + ": replica " + replica + " has " + sig + ", first had " + first);
      }
    }
  }

  static Map<String, DiskInfo> disks() {
    Map<String, DiskInfo> disks = new HashMap<>();
    disks.put("disk1", new DiskInfo("disk1", 64L * 1024 * 1024 * 1024, 100, 100, 0));
    return disks;
  }

  static WorkerStatus status(Msg msg, boolean legacyWorker) {
    long stateStartTime = 1_000_000L + msg.pos * 1_000L;
    return legacyWorker
        ? new WorkerStatus(msg.state.pb.getNumber(), stateStartTime)
        : new WorkerStatus(msg.state.pb.getNumber(), stateStartTime, msg.gen);
  }

  static long echo(Msg msg, boolean legacyWorker) {
    return legacyWorker ? WorkerStatus.UNKNOWN_EVENT_GENERATION : msg.gen;
  }

  static Reply reply(boolean registered, WorkerEventInfo info) {
    return new Reply(registered, Ev.of(info), info == null ? 0 : info.getGeneration());
  }

  /** The real single-master code. Master.scala's registration check is replayed here. */
  static final class RealSingle implements Master {
    final SingleMasterMetaManager meta =
        new SingleMasterMetaManager(RPC_ENV, new CelebornConf(), RACK_RESOLVER);
    final Set<Integer> applied = new HashSet<>();

    @Override
    public int replicas() {
      return 1;
    }

    @Override
    public boolean batching() {
      return false;
    }

    @Override
    public Reply heartbeat(Msg msg, boolean legacyWorker) {
      if (!meta.workersMap.containsKey(W.toUniqueId())) {
        return reply(false, meta.workerEventInfos.get(W));
      }
      meta.handleWorkerHeartbeat(
          HOST,
          1,
          2,
          3,
          4,
          disks(),
          new HashMap<>(),
          msg.id,
          false,
          status(msg, legacyWorker),
          REGISTRATION_ID,
          msg.requestId);
      applied.add(msg.id);
      return reply(true, meta.workerEventInfos.get(W));
    }

    @Override
    public void report(Msg msg, boolean legacyWorker) {
      meta.handleReportWorkerDecommission(
          Collections.singletonList(W), echo(msg, legacyWorker), msg.requestId);
      applied.add(msg.id);
    }

    @Override
    public long register(Msg msg) {
      meta.handleRegisterWorker(
          HOST, 1, 2, 3, 4, 5, "rack1", disks(), new HashMap<>(), REGISTRATION_ID, msg.requestId);
      applied.add(msg.id);
      return meta.getRegistrationGeneration(W, REGISTRATION_ID);
    }

    @Override
    public void lost() {
      meta.handleWorkerLost(HOST, 1, 2, 3, 4, REGISTRATION_ID, MasterClient.genRequestId());
    }

    @Override
    public void admin(Ev ev, boolean legacy) {
      if (legacy) {
        throw new UnsupportedOperationException("a single master has no log to replay");
      }
      meta.handleWorkerEvent(
          ev.type.getNumber(), Collections.singletonList(W), MasterClient.genRequestId());
    }

    @Override
    public void flush() {}

    @Override
    public boolean applyNext(int r) {
      return false;
    }

    @Override
    public void leaderChange() {}

    @Override
    public int leader() {
      return 0;
    }

    @Override
    public void installSnapshot(int r, boolean oldFormat) {
      throw new UnsupportedOperationException("a single master has no followers");
    }

    @Override
    public void setGeneration(boolean enabled) {}

    @Override
    public boolean member(int r) {
      return meta.decommissionWorkers.contains(W);
    }

    @Override
    public Ev event(int r) {
      return Ev.of(meta.workerEventInfos.get(W));
    }

    @Override
    public boolean available(int r) {
      return meta.availableWorkers.contains(W);
    }

    @Override
    public Set<Integer> applied(int r) {
      return applied;
    }

    @Override
    public List<String> agreementViolations() {
      return Collections.emptyList();
    }

    @Override
    public void close() {}
  }

  /**
   * The real HA code: one HAMasterMetaManager and MetaHandler per replica. Raft is a shared log.
   * The leader applies an entry when it is submitted, followers apply it when the harness says so.
   * A replica in {@code oldCode} stands for a master that predates generations: it neither writes
   * nor reads the generation fields.
   */
  static final class RealHa implements Master {
    final boolean batch;
    final int n;
    final CelebornConf[] confs;
    final HAMasterMetaManager[] metas;
    final MetaHandler[] handlers;
    final int[] appliedIndex;
    final List<Set<Integer>> applied = new ArrayList<>();
    final List<ResourceProtos.ResourceRequest> log = new ArrayList<>();
    // Worker message of each report and registration entry. HA reports use a fresh request id.
    final List<Integer> entryMsg = new ArrayList<>();
    final Set<Integer> oldCode;
    final Agreement agreement = new Agreement();
    int leader = 0;
    Integer currentMsg;

    RealHa(boolean batch, int n, Set<Integer> oldCode, boolean generation) {
      this.batch = batch;
      this.n = n;
      this.oldCode = oldCode;
      confs = new CelebornConf[n];
      metas = new HAMasterMetaManager[n];
      handlers = new MetaHandler[n];
      appliedIndex = new int[n];
      for (int i = 0; i < n; i++) {
        final int replica = i;
        confs[i] = new CelebornConf();
        if (batch) {
          confs[i].set(CelebornConf.MASTER_HA_HEARTBEAT_BATCH_ENABLED().key(), "true");
          // Flushed only by the harness.
          confs[i].set(CelebornConf.MASTER_HA_HEARTBEAT_BATCH_INTERVAL().key(), "1h");
        }
        metas[i] =
            new HAMasterMetaManager(
                null, confs[i], RACK_RESOLVER, Mockito.mock(ApplicationMetricsSource.class));
        handlers[i] = new MetaHandler(metas[i]);
        HARaftServer raft = Mockito.mock(HARaftServer.class, Mockito.withSettings().stubOnly());
        Mockito.when(raft.isLeader()).thenAnswer(inv -> leader == replica);
        Mockito.when(raft.submitRequest(any()))
            .thenAnswer(
                inv -> {
                  if (leader != replica) {
                    throw new IllegalStateException("replica " + replica + " is not the leader");
                  }
                  ResourceProtos.ResourceRequest entry = inv.getArgument(0);
                  if (oldCode.contains(replica)) {
                    entry = stripGenerations(entry);
                  }
                  log.add(entry);
                  boolean workerCall =
                      entry.getCmdType() == ResourceProtos.Type.ReportWorkerDecommission
                          || entry.getCmdType() == ResourceProtos.Type.RegisterWorker;
                  entryMsg.add(workerCall ? currentMsg : null);
                  while (applyNext(replica)) {}
                  return ResourceProtos.ResourceResponse.getDefaultInstance();
                });
        metas[i].setRatisServer(raft);
        applied.add(new HashSet<>());
      }
      setGeneration(generation);
    }

    HAMasterMetaManager leaderMeta() {
      return metas[leader];
    }

    boolean oldLeader() {
      return oldCode.contains(leader);
    }

    @Override
    public int replicas() {
      return n;
    }

    @Override
    public boolean batching() {
      return batch;
    }

    @Override
    public void setGeneration(boolean enabled) {
      for (int i = 0; i < n; i++) {
        confs[i].set(
            CelebornConf.MASTER_HA_WORKER_EVENT_GENERATION_ENABLED().key(),
            Boolean.toString(enabled && !oldCode.contains(i)));
      }
    }

    @Override
    public Reply heartbeat(Msg msg, boolean legacyWorker) {
      HAMasterMetaManager meta = leaderMeta();
      if (!meta.workersMap.containsKey(W.toUniqueId())) {
        return replyFromLeader(false);
      }
      meta.handleWorkerHeartbeat(
          HOST,
          1,
          2,
          3,
          4,
          disks(),
          new HashMap<>(),
          msg.id,
          false,
          status(msg, legacyWorker),
          REGISTRATION_ID,
          msg.requestId);
      return replyFromLeader(true);
    }

    private Reply replyFromLeader(boolean registered) {
      Reply r = reply(registered, leaderMeta().workerEventInfos.get(W));
      // An old leader's reply has no generation field.
      return oldLeader() ? new Reply(r.registered, r.event, 0) : r;
    }

    @Override
    public void report(Msg msg, boolean legacyWorker) {
      currentMsg = msg.id;
      try {
        leaderMeta()
            .handleReportWorkerDecommission(
                Collections.singletonList(W), echo(msg, legacyWorker), msg.requestId);
      } finally {
        currentMsg = null;
      }
    }

    @Override
    public long register(Msg msg) {
      currentMsg = msg.id;
      try {
        leaderMeta()
            .handleRegisterWorker(
                HOST,
                1,
                2,
                3,
                4,
                5,
                "rack1",
                disks(),
                new HashMap<>(),
                REGISTRATION_ID,
                msg.requestId);
      } finally {
        currentMsg = null;
      }
      return oldLeader() ? 0 : leaderMeta().getRegistrationGeneration(W, REGISTRATION_ID);
    }

    @Override
    public void lost() {
      leaderMeta().handleWorkerLost(HOST, 1, 2, 3, 4, REGISTRATION_ID, MasterClient.genRequestId());
    }

    @Override
    public void admin(Ev ev, boolean legacy) {
      if (legacy) {
        // Written by a leader from before generations: no marker.
        leaderMeta()
            .getRatisServer()
            .submitRequest(
                ResourceProtos.ResourceRequest.newBuilder()
                    .setCmdType(ResourceProtos.Type.WorkerEvent)
                    .setRequestId(MasterClient.genRequestId())
                    .setWorkerEventRequest(
                        ResourceProtos.WorkerEventRequest.newBuilder()
                            .setWorkerEventType(
                                ResourceProtos.WorkerEventType.forNumber(ev.type.getNumber()))
                            .addWorkerAddress(MetaUtil.infoToAddr(W))
                            .build())
                    .build());
      } else {
        leaderMeta()
            .handleWorkerEvent(
                ev.type.getNumber(), Collections.singletonList(W), MasterClient.genRequestId());
      }
    }

    @Override
    public void flush() {
      if (batch) {
        leaderMeta().getHeartbeatAggregator().flush();
      }
    }

    @Override
    public boolean applyNext(int r) {
      if (appliedIndex[r] >= log.size()) {
        return false;
      }
      ResourceProtos.ResourceRequest entry = log.get(appliedIndex[r]);
      // Raft log indexes start at 1.
      long logIndex = appliedIndex[r] + 1L;
      try {
        if (oldCode.contains(r)) {
          handlers[r].handleWriteRequest(
              PbMetaRequest.parseFrom(stripGenerations(entry).toByteString()));
        } else {
          handlers[r].handleWriteRequest(PbMetaRequest.parseFrom(entry.toByteString()), logIndex);
        }
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
      Integer worker = entryMsg.get(appliedIndex[r]);
      appliedIndex[r]++;
      for (Integer id : msgIds(entry, worker)) {
        applied.get(r).add(id);
      }
      agreement.check(appliedIndex[r], r, member(r), event(r));
      return true;
    }

    private List<Integer> msgIds(ResourceProtos.ResourceRequest entry, Integer worker) {
      List<Integer> ids = new ArrayList<>();
      switch (entry.getCmdType()) {
        case WorkerHeartbeat:
          ids.add((int) entry.getWorkerHeartbeatRequest().getTime());
          break;
        case BatchHeartbeat:
          for (ResourceProtos.WorkerHeartbeatRequest hb :
              entry.getBatchHeartbeatRequest().getWorkerHeartbeatsList()) {
            ids.add((int) hb.getTime());
          }
          break;
        default:
          if (worker != null) {
            ids.add(worker);
          }
      }
      return ids;
    }

    @Override
    public void leaderChange() {
      int next = (leader + 1) % n;
      while (applyNext(next)) {}
      int old = leader;
      leader = next;
      if (batch) {
        // The deposed leader's queue is lost: its flush no longer submits.
        try {
          metas[old].getHeartbeatAggregator().flush();
        } catch (RuntimeException expected) {
        }
      }
    }

    @Override
    public int leader() {
      return leader;
    }

    @Override
    public void installSnapshot(int r, boolean oldFormat) {
      if (r == leader) {
        throw new IllegalArgumentException("the leader does not install snapshots");
      }
      try {
        File file = Files.createTempFile("decommission-reordering", ".snapshot").toFile();
        try {
          leaderMeta().writeMetaInfoToFile(file);
          if (oldFormat) {
            PbSnapshotMetaInfo.Builder snapshot =
                PbSnapshotMetaInfo.parseFrom(Files.readAllBytes(file.toPath())).toBuilder();
            snapshot.clearWorkerDecommissionFences();
            Map<String, PbWorkerEventInfo> events = new HashMap<>();
            snapshot
                .getWorkerEventInfosMap()
                .forEach((k, v) -> events.put(k, v.toBuilder().clearGeneration().build()));
            snapshot.clearWorkerEventInfos().putAllWorkerEventInfos(events);
            Files.write(file.toPath(), snapshot.build().toByteArray());
          }
          metas[r].restoreMetaFromFile(file);
        } finally {
          file.delete();
        }
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
      appliedIndex[r] = appliedIndex[leader];
      applied.get(r).clear();
      applied.get(r).addAll(applied.get(leader));
    }

    @Override
    public boolean member(int r) {
      return metas[r].decommissionWorkers.contains(W);
    }

    @Override
    public Ev event(int r) {
      return Ev.of(metas[r].workerEventInfos.get(W));
    }

    @Override
    public boolean available(int r) {
      return metas[r].availableWorkers.contains(W);
    }

    @Override
    public Set<Integer> applied(int r) {
      return applied.get(r);
    }

    @Override
    public List<String> agreementViolations() {
      return agreement.violations;
    }

    @Override
    public void close() {
      if (batch) {
        for (HAMasterMetaManager meta : metas) {
          meta.getHeartbeatAggregator().stop();
        }
      }
    }
  }

  /** What a master from before generations writes and reads: none of the generation fields. */
  static ResourceProtos.ResourceRequest stripGenerations(ResourceProtos.ResourceRequest entry) {
    ResourceProtos.ResourceRequest.Builder b = entry.toBuilder();
    if (b.hasRegisterWorkerRequest()) {
      b.getRegisterWorkerRequestBuilder().clearAssignGeneration();
    }
    if (b.hasWorkerEventRequest()) {
      b.getWorkerEventRequestBuilder().clearAssignGeneration();
    }
    if (b.hasReportWorkerDecommissionRequest()) {
      b.getReportWorkerDecommissionRequestBuilder().clearEventGeneration();
    }
    if (b.hasWorkerHeartbeatRequest() && b.getWorkerHeartbeatRequest().hasWorkerStatus()) {
      b.getWorkerHeartbeatRequestBuilder().getWorkerStatusBuilder().clearEventGeneration();
    }
    if (b.hasBatchHeartbeatRequest()) {
      for (ResourceProtos.WorkerHeartbeatRequest.Builder hb :
          b.getBatchHeartbeatRequestBuilder().getWorkerHeartbeatsBuilderList()) {
        if (hb.hasWorkerStatus()) {
          hb.getWorkerStatusBuilder().clearEventGeneration();
        }
      }
    }
    return b.build();
  }

  // ---------------------------------------------------------------------------------------------
  // One execution
  // ---------------------------------------------------------------------------------------------

  static final class Run {
    final Master master;
    final boolean legacyWorker;
    final Limits limits;
    final List<Msg> msgs = new ArrayList<>();
    final Map<String, Msg> byLabel = new HashMap<>();
    // In-flight copies, oldest first.
    final List<Msg> net = new ArrayList<>();
    final List<String> trace = new ArrayList<>();
    final List<String> violations = new ArrayList<>();

    // Worker process.
    int inc = 1;
    long pos;
    int run;
    // WorkerStatusManager's event generation echo.
    long echo;
    WState state = WState.NORMAL;
    Msg hbCall;
    Msg dtiReport;
    Msg restReport;
    Msg regReport;
    boolean restDone;

    int hbCount;
    int reportCount;
    int registerCount;
    int adminCount;
    Ev lastAdmin;
    boolean restarted;
    boolean expired;
    boolean leaderChanged;
    int agreementSeen;

    Run(Master master, boolean legacyWorker, Limits limits) {
      this.master = master;
      this.legacyWorker = legacyWorker;
      this.limits = limits;
      register();
    }

    private Msg newMsg(Kind kind) {
      String label;
      if (kind == Kind.HB) {
        label = "h" + (++hbCount);
      } else if (kind == Kind.REPORT) {
        label = "r" + (++reportCount);
      } else {
        label = "g" + (++registerCount);
      }
      Msg m = new Msg(msgs.size(), label, kind, inc, pos, state, run, echo);
      msgs.add(m);
      byLabel.put(label, m);
      return m;
    }

    private void register() {
      Msg g = newMsg(Kind.REGISTER);
      g.sent = 1;
      long gen = master.register(g);
      g.done = true;
      if (!legacyWorker) {
        // WorkerStatusManager.onRegistered: set, not raised.
        echo = gen;
      }
      // Registration drops the pending admin event, as on main. A draining worker stays draining.
      if (state == WState.NORMAL) {
        lastAdmin = null;
      } else if (!restDone) {
        lastAdmin = Ev.DTI;
      }
      if (!legacyWorker && state != WState.NORMAL) {
        // The registration removed the worker from the list, so a draining worker reports again.
        regReport = newMsg(Kind.REPORT);
        send(regReport);
      }
    }

    private void transition(WState to) {
      if (state == WState.NORMAL && to != WState.NORMAL) {
        run++;
      }
      state = to;
      pos++;
    }

    private void send(Msg m) {
      m.sent++;
      net.add(m);
    }

    private boolean outstanding(Msg m) {
      return m != null && !m.done && m.inc == inc;
    }

    private void onReply(Msg m, Reply reply) {
      if (!outstanding(m)) {
        return;
      }
      m.done = true;
      if (m == hbCall) {
        hbCall = null;
        if (!reply.registered) {
          register();
          return;
        }
        if (!legacyWorker) {
          // WorkerStatusManager.handleMasterEvent.
          if (reply.gen > 0 && reply.gen < echo) {
            return;
          }
          echo = Math.max(echo, reply.gen);
        }
        if (reply.event == Ev.DTI && state == WState.NORMAL) {
          transition(WState.DTI);
          dtiReport = newMsg(Kind.REPORT);
          send(dtiReport);
        } else if (reply.event == Ev.RECOM && (state == WState.DTI || state == WState.IDLE)) {
          transition(WState.NORMAL);
        }
      } else if (m == dtiReport) {
        dtiReport = null;
      } else if (m == restReport) {
        restReport = null;
      } else if (m == regReport) {
        regReport = null;
      }
    }

    private void deliver(Msg m, boolean replyLost) {
      int i = net.indexOf(m);
      if (i < 0) {
        throw new IllegalStateException("no copy of " + m.label + " in flight");
      }
      net.remove(i);
      Reply reply;
      if (m.kind == Kind.HB) {
        reply = master.heartbeat(m, legacyWorker);
      } else {
        master.report(m, legacyWorker);
        reply = new Reply(true, null, 0);
      }
      if (!replyLost) {
        onReply(m, reply);
      }
    }

    List<String> enabled() {
      List<String> acts = new ArrayList<>();
      if (adminCount < limits.maxAdmin) {
        acts.add("admin DTI");
        acts.add("admin RECOM");
      }
      if (hbCall == null && dtiReport == null && hbCount < limits.maxHb) {
        acts.add("hb");
        acts.add("build");
      }
      Set<Msg> seen = new HashSet<>();
      for (Msg m : net) {
        if (seen.add(m)) {
          acts.add("deliver " + m.label);
          if (limits.loseReplies && outstanding(m)) {
            acts.add("lose " + m.label);
          }
        }
      }
      for (Msg m : Arrays.asList(hbCall, dtiReport, restReport, regReport)) {
        if (outstanding(m) && m.sent < limits.maxSends) {
          acts.add("retry " + m.label);
        }
      }
      for (Msg m : Arrays.asList(hbCall, dtiReport, restReport, regReport)) {
        if (outstanding(m) && m.sent > 0) {
          acts.add("giveup " + m.label);
        }
      }
      if (state == WState.DTI && hbCall == null && dtiReport == null) {
        acts.add("toIdle");
      }
      if (limits.rest && !restDone && state != WState.DECOM) {
        acts.add("rest");
      }
      if (limits.restart && !restarted) {
        acts.add("restart");
      }
      if (limits.expire && !expired) {
        acts.add("expire");
      }
      if (master.batching()) {
        acts.add("flush");
      }
      for (int r = 0; r < master.replicas(); r++) {
        if (r != master.leader()) {
          acts.add("apply " + r);
        }
      }
      if (limits.leader && master.replicas() > 1 && !leaderChanged) {
        acts.add("leader");
      }
      return acts;
    }

    void step(String action) {
      trace.add(action);
      String[] p = action.split(" ");
      switch (p[0]) {
        case "admin":
          adminCount++;
          boolean legacy = p[1].startsWith("LEGACY_");
          Ev ev = Ev.valueOf(legacy ? p[1].substring(7) : p[1]);
          lastAdmin = ev;
          master.admin(ev, legacy);
          break;
        case "hb":
        case "build":
          if (hbCall != null || dtiReport != null) {
            throw new IllegalStateException("heartbeat thread is busy");
          }
          // "build" reads the status now and leaves the send for a later "retry".
          hbCall = newMsg(Kind.HB);
          if (p[0].equals("hb")) {
            send(hbCall);
          }
          break;
        case "deliver":
          deliver(byLabel.get(p[1]), false);
          break;
        case "lose":
          deliver(byLabel.get(p[1]), true);
          break;
        case "retry":
          send(byLabel.get(p[1]));
          break;
        case "giveup":
          {
            // The call fails on the worker side, the copy in flight still lands later. A heartbeat
            // that times out frees the heartbeat thread for the next one.
            Msg m = byLabel.get(p[1]);
            if (!outstanding(m) || (m.kind != Kind.REPORT && m != hbCall)) {
              throw new IllegalStateException(p[1] + " is not an outstanding report or heartbeat");
            }
            m.done = true;
            if (m == hbCall) {
              hbCall = null;
            } else if (m == dtiReport) {
              dtiReport = null;
            } else if (m == restReport) {
              restReport = null;
            } else if (m == regReport) {
              regReport = null;
            }
            break;
          }
        case "toIdle":
          if (state != WState.DTI) {
            throw new IllegalStateException("not draining");
          }
          transition(WState.IDLE);
          break;
        case "rest":
          restDone = true;
          transition(WState.DECOM);
          restReport = newMsg(Kind.REPORT);
          send(restReport);
          break;
        case "restart":
          restarted = true;
          master.lost();
          inc++;
          state = WState.NORMAL;
          pos++;
          echo = 0;
          hbCall = null;
          dtiReport = null;
          restReport = null;
          regReport = null;
          restDone = false;
          lastAdmin = null;
          register();
          break;
        case "expire":
          // The master times the worker out. It learns on its next heartbeat and registers again.
          expired = true;
          master.flush();
          master.lost();
          break;
        case "flush":
          master.flush();
          break;
        case "apply":
          master.applyNext(Integer.parseInt(p[1]));
          break;
        case "catchup":
          for (int r = 0; r < master.replicas(); r++) {
            while (master.applyNext(r)) {}
          }
          break;
        case "leader":
          leaderChanged = true;
          master.leaderChange();
          break;
        case "snapshot":
        case "oldsnapshot":
          master.installSnapshot(Integer.parseInt(p[1]), p[0].equals("oldsnapshot"));
          break;
        case "generation":
          master.setGeneration(Boolean.parseBoolean(p[1]));
          break;
        default:
          throw new IllegalArgumentException(action);
      }
      check();
    }

    /** I1, I2, I3 on every replica. */
    void check() {
      for (int r = 0; r < master.replicas(); r++) {
        Msg latest = null;
        long lastRegister = -1;
        for (Integer id : master.applied(r)) {
          Msg m = msgs.get(id);
          if (latest == null || m.pos > latest.pos) {
            latest = m;
          }
        }
        if (latest == null) {
          continue;
        }
        for (Integer id : master.applied(r)) {
          Msg m = msgs.get(id);
          if (m.kind == Kind.REGISTER && m.inc == latest.inc) {
            lastRegister = Math.max(lastRegister, m.id);
          }
        }
        boolean reportedThisRun = false;
        for (Integer id : master.applied(r)) {
          Msg m = msgs.get(id);
          if (m.kind == Kind.REPORT
              && m.inc == latest.inc
              && m.run == latest.run
              && m.id > lastRegister) {
            reportedThisRun = true;
          }
        }
        boolean member = master.member(r);
        if (latest.state == WState.NORMAL && member) {
          violations.add("I2 replica " + r + ": latest applied " + latest + " but member");
        }
        if (latest.state != WState.NORMAL && reportedThisRun && !member) {
          violations.add(
              "I1 replica "
                  + r
                  + ": latest applied "
                  + latest
                  + " in drain run "
                  + latest.run
                  + " whose report was applied, but not member");
        }
      }
      List<String> agreement = master.agreementViolations();
      while (agreementSeen < agreement.size()) {
        violations.add("I3 " + agreement.get(agreementSeen++));
      }
    }

    /** Delivers every copy in flight and retries calls whose reply was lost, until none is left. */
    private void settle() {
      while (true) {
        if (!net.isEmpty()) {
          step("deliver " + net.get(0).label);
          continue;
        }
        Msg stuck = null;
        for (Msg m : Arrays.asList(dtiReport, restReport, regReport, hbCall)) {
          if (outstanding(m)) {
            stuck = m;
            break;
          }
        }
        if (stuck == null) {
          return;
        }
        step("retry " + stuck.label);
      }
    }

    /** Lets everything in flight land, then runs fault-free heartbeats, then checks I4. */
    void tail() {
      trace.add("|tail|");
      limits.maxHb = Integer.MAX_VALUE;
      for (int round = 0; round < 8; round++) {
        settle();
        if (state == WState.DTI && dtiReport == null) {
          step("toIdle");
        }
        step("hb");
        step("deliver " + hbCall.label);
        if (master.batching()) {
          step("flush");
        }
      }
      settle();
      step("catchup");
      String expect;
      boolean wantMember = false;
      boolean wantAvailable = false;
      if (restDone) {
        expect = "InDecommission and member";
        wantMember = true;
      } else if (lastAdmin == Ev.DTI) {
        expect = "Idle and member";
        wantMember = true;
      } else {
        expect = "Normal, not member, available";
        wantAvailable = true;
      }
      WState wantState = restDone ? WState.DECOM : wantMember ? WState.IDLE : WState.NORMAL;
      for (int r = 0; r < master.replicas(); r++) {
        boolean ok =
            state == wantState
                && master.member(r) == wantMember
                && (!wantAvailable || r != master.leader() || master.available(r));
        if (!ok) {
          violations.add(
              "I4 replica "
                  + r
                  + ": want "
                  + expect
                  + ", got worker "
                  + state
                  + " member="
                  + master.member(r)
                  + " event="
                  + master.event(r)
                  + " available="
                  + master.available(r));
        }
      }
    }

    void close() {
      master.close();
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Configurations, exploration, reporting
  // ---------------------------------------------------------------------------------------------

  static final class Config {
    final String name;
    final boolean legacyWorker;
    final Function<Void, Master> factory;
    final boolean batching;
    final int replicas;

    Config(String name, boolean legacyWorker, Function<Void, Master> factory) {
      this.name = name;
      this.legacyWorker = legacyWorker;
      this.factory = factory;
      Master probe = factory.apply(null);
      this.batching = probe.batching();
      this.replicas = probe.replicas();
      probe.close();
    }

    Run newRun(Limits limits) {
      return new Run(factory.apply(null), legacyWorker, limits);
    }
  }

  static Set<Integer> none() {
    return Collections.emptySet();
  }

  static final Config G_SINGLE = new Config("g/single", false, v -> new RealSingle());
  static final Config G_HA = new Config("g/ha", false, v -> new RealHa(false, 2, none(), true));
  static final Config G_HA_BATCH =
      new Config("g/ha-batch", false, v -> new RealHa(true, 2, none(), true));
  static final List<Config> G = Arrays.asList(G_SINGLE, G_HA, G_HA_BATCH);

  // Main's rules: a worker that sends no echo, or HA masters with the generation turned off.
  static final Config LEGACY_WORKER_HA =
      new Config("legacy-worker/ha", true, v -> new RealHa(false, 2, none(), true));
  static final Config GENERATION_OFF_HA =
      new Config("generation-off/ha", false, v -> new RealHa(false, 2, none(), false));

  static final class Report {
    final String config;
    long schedules;
    long steps;
    final Map<String, Integer> counts = new TreeMap<>();
    // invariant -> shortest traces
    final Map<String, List<String>> examples = new TreeMap<>();
    final Map<String, String> scenarios = new LinkedHashMap<>();

    Report(String config) {
      this.config = config;
    }

    synchronized void add(Run run, String source) {
      Set<String> kinds = new HashSet<>();
      for (String v : run.violations) {
        String inv = v.substring(0, 2);
        if (!kinds.add(inv)) {
          continue;
        }
        counts.merge(inv, 1, Integer::sum);
        List<String> ex = examples.computeIfAbsent(inv, k -> new ArrayList<>());
        String line = "[" + source + "] " + String.join(", ", run.trace) + "\n      -> " + v;
        ex.add(line);
        ex.sort((a, b) -> Integer.compare(a.length(), b.length()));
        if (ex.size() > 4) {
          ex.remove(ex.size() - 1);
        }
      }
    }

    int total() {
      int t = 0;
      for (int c : counts.values()) {
        t += c;
      }
      return t;
    }
  }

  static Report report(Config config, String profile) {
    synchronized (REPORTS) {
      return REPORTS.computeIfAbsent(config.name + profile, Report::new);
    }
  }

  static List<String> dedupe(List<String> violations) {
    Map<String, String> first = new LinkedHashMap<>();
    for (String v : violations) {
      first.putIfAbsent(v.substring(0, 2), v);
    }
    return new ArrayList<>(first.values());
  }

  /** Replays a fixed schedule then a fault-free tail. Returns the violations. */
  static List<String> runScenario(Config config, String name, String... actions) {
    Limits limits = new Limits();
    limits.maxAdmin = Integer.MAX_VALUE;
    limits.maxHb = Integer.MAX_VALUE;
    limits.maxSends = Integer.MAX_VALUE;
    List<String> steps = new ArrayList<>();
    for (String a : actions) {
      if (a.equals("flush") && !config.batching) {
        continue;
      }
      if (a.equals("catchup") && config.replicas == 1) {
        continue;
      }
      steps.add(a);
    }
    Run run = config.newRun(limits);
    try {
      for (String a : steps) {
        run.step(a);
      }
      run.tail();
    } finally {
      run.close();
    }
    Report rep = report(config, "");
    rep.scenarios.put(
        name, run.violations.isEmpty() ? "ok" : String.join("; ", dedupe(run.violations)));
    rep.add(run, "scenario " + name);
    return run.violations;
  }

  /** Exhaustive DFS to the given depth below a prefix, replaying each prefix from scratch. */
  static void explore(Config config, Limits limits, List<String> prefix, int depth) {
    Run run = config.newRun(limits.copy());
    List<String> acts;
    try {
      for (String a : prefix) {
        run.step(a);
      }
      Report rep = report(config, limits.profile);
      rep.schedules++;
      rep.steps += prefix.size();
      if (!run.violations.isEmpty()) {
        rep.add(run, "dfs");
        return;
      }
      acts = depth == 0 ? Collections.emptyList() : run.enabled();
      run.tail();
      if (!run.violations.isEmpty()) {
        rep.add(run, "dfs+tail");
      }
    } finally {
      run.close();
    }
    for (String a : acts) {
      List<String> next = new ArrayList<>(prefix);
      next.add(a);
      explore(config, limits, next, depth - 1);
    }
  }

  static void randomWalks(Config config, Limits limits, long seed, int walks, int length) {
    Random random = new Random(seed);
    Report rep = report(config, limits.profile);
    for (int w = 0; w < walks; w++) {
      Run run = config.newRun(limits.copy());
      try {
        for (int i = 0; i < length && run.violations.isEmpty(); i++) {
          List<String> acts = run.enabled();
          if (acts.isEmpty()) {
            break;
          }
          run.step(acts.get(random.nextInt(acts.size())));
        }
        if (run.violations.isEmpty()) {
          run.tail();
        }
        rep.schedules++;
        rep.steps += run.trace.size();
        if (!run.violations.isEmpty()) {
          rep.add(run, "random seed " + seed + " walk " + w);
        }
      } finally {
        run.close();
      }
    }
  }

  // Exhaustive search starts from a few states that are otherwise many steps deep.
  static final List<List<String>> SEEDS =
      Arrays.asList(
          Collections.emptyList(),
          // Draining, report in flight, a second copy of the Normal heartbeat still in flight.
          Arrays.asList("admin DTI", "hb", "retry h1", "deliver h1"),
          // Idle and a member, Recommission pending.
          Arrays.asList(
              "admin DTI",
              "hb",
              "deliver h1",
              "deliver r1",
              "toIdle",
              "hb",
              "deliver h2",
              "flush",
              "admin RECOM"),
          // Idle with stale copies of the Normal heartbeat and of the report in flight.
          Arrays.asList(
              "admin DTI",
              "hb",
              "retry h1",
              "deliver h1",
              "retry r1",
              "deliver r1",
              "toIdle",
              "hb",
              "deliver h2"));

  /** Runs once without worker restarts, so restart-only findings do not hide the rest. */
  static void exploreAll(Config config) {
    for (boolean restart : new boolean[] {false, true}) {
      Limits limits = new Limits();
      limits.restart = restart;
      limits.expire = restart;
      limits.profile = restart ? " [with restarts]" : " [no restarts]";
      for (List<String> s : SEEDS) {
        List<String> seed = new ArrayList<>(s);
        if (!config.batching) {
          seed.remove("flush");
        }
        explore(config, limits, seed, s.isEmpty() ? DEPTH + 1 : DEPTH);
      }
      randomWalks(config, limits, SEED, WALKS, WALK_LENGTH);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Named cases. Each is the reported order, driven through the worker model, so message labels
  // are the model's, not the reviewer's. IDs follow the generation redesign report.
  // ---------------------------------------------------------------------------------------------

  static final String[] DRAIN_TO_IDLE = {
    "admin DTI", "hb", "deliver h1", "deliver r1", "toIdle", "hb", "deliver h2"
  };

  static String[] concat(String[]... parts) {
    List<String> all = new ArrayList<>();
    for (String[] p : parts) {
      all.addAll(Arrays.asList(p));
    }
    return all.toArray(new String[0]);
  }

  /** Cases that run on every configuration. */
  static Map<String, String[]> cases() {
    Map<String, String[]> s = new LinkedHashMap<>();
    // The fix itself: a recommissioned worker leaves the decommission list.
    s.put(
        "recommission-clears-membership",
        concat(
            DRAIN_TO_IDLE,
            new String[] {
              "flush", "admin RECOM", "hb", "deliver h3", "hb", "deliver h4", "flush"
            }));
    // DTI arrives in the reply to a queued Normal heartbeat, the report applies before the flush.
    s.put(
        "R1-queued-normal-after-report",
        new String[] {"admin DTI", "hb", "deliver h1", "deliver r1", "flush", "hb", "deliver h2"});
    // The original Normal RPC stalls and applies after its retry, the drain and the report.
    s.put(
        "R2-original-after-retry",
        new String[] {
          "admin DTI",
          "hb",
          "retry h1",
          "lose h1",
          "flush",
          "retry h1",
          "deliver h1",
          "deliver r1",
          "hb",
          "deliver h2",
          "flush",
          "deliver h1",
          "flush"
        });
    // A pre-drain Normal applies while Recommission is pending, before any reply carried it.
    s.put(
        "R3-pre-drain-normal-consumes-recommission",
        new String[] {
          "admin DTI",
          "hb",
          "retry h1",
          "deliver h1",
          "deliver r1",
          "toIdle",
          "hb",
          "deliver h2",
          "flush",
          "admin RECOM",
          "deliver h1",
          "flush"
        });
    // A delayed report retry lands after the worker was recommissioned.
    s.put(
        "R4-late-report-retry-after-recommission",
        concat(
            new String[] {"admin DTI", "hb", "deliver h1", "retry r1", "deliver r1"},
            new String[] {"toIdle", "hb", "deliver h2", "flush", "admin RECOM", "hb", "deliver h3"},
            new String[] {"hb", "deliver h4", "flush", "deliver r1", "hb", "deliver h5", "flush"}));
    // Recommission rides on an Idle heartbeat whose reply is lost, then an older pre-drain Normal.
    s.put(
        "R6-older-normal-after-delivery",
        concat(
            new String[] {"admin DTI", "hb", "retry h1", "deliver h1", "deliver r1", "toIdle"},
            new String[] {"hb", "deliver h2", "flush", "admin RECOM", "hb", "lose h3", "flush"},
            new String[] {"deliver h1", "flush"}));
    // Recommission delivered, then a REST drain whose report lands before the in-flight Normal.
    s.put(
        "R7-older-confirmation-after-local-report",
        concat(
            DRAIN_TO_IDLE,
            new String[] {"flush", "admin RECOM", "hb", "deliver h3", "hb", "rest", "deliver r2"},
            new String[] {"deliver h4", "flush"}));
    // A one-way drain's report lands after an InDecommission heartbeat answered a Recommission.
    s.put(
        "R8-one-way-drain-report-late",
        concat(
            DRAIN_TO_IDLE,
            new String[] {"flush", "rest", "admin RECOM", "hb", "deliver h3", "flush"},
            new String[] {"deliver r2", "flush"}));
    // An old process's in-flight heartbeat lands after the worker re-registered on the same ports.
    s.put(
        "R9-old-process-heartbeat-after-reregister",
        concat(
            DRAIN_TO_IDLE,
            new String[] {"flush", "admin RECOM", "hb", "deliver h3", "hb", "deliver h4"},
            new String[] {"hb", "deliver h5", "hb", "deliver h6", "hb", "deliver h7", "hb"},
            // h8 (old process) is in flight across the restart.
            new String[] {"restart", "admin DTI", "hb", "deliver h9", "deliver r2", "toIdle"},
            new String[] {"hb", "deliver h10", "flush", "admin RECOM", "hb", "deliver h11"},
            new String[] {"flush", "deliver h8", "flush", "admin DTI", "hb", "deliver h12"},
            new String[] {"deliver r3", "flush"}));
    // The worker processed a Recommission, then the admin issues DecommissionThenIdle and cancels
    // it before the worker sees it. The Normal heartbeats must still take it off the list.
    s.put(
        "N3-cancelled-decommission-after-recommission",
        concat(
            DRAIN_TO_IDLE,
            new String[] {"flush", "admin RECOM", "hb", "deliver h3", "flush"},
            new String[] {"admin DTI", "admin NONE", "hb", "deliver h4", "flush"}));
    // The Idle heartbeat whose reply carries Recommission is coalesced with the next Normal.
    s.put(
        "R10-coalesced-delivery",
        concat(
            DRAIN_TO_IDLE,
            new String[] {
              "flush", "admin RECOM", "hb", "deliver h3", "hb", "deliver h4", "flush"
            }));
    // Two stale Normal copies land back to back after the Recommission.
    s.put(
        "K1-two-stale-normals",
        concat(
            new String[] {"hb", "retry h1", "retry h1", "admin DTI", "deliver h1", "deliver r1"},
            new String[] {"toIdle", "hb", "deliver h2", "flush", "admin RECOM"},
            new String[] {"deliver h1", "flush", "deliver h1", "flush"}));
    // The reply carrying Recommission is lost, then a stale Normal lands.
    s.put(
        "K2-lost-reply-then-stale-normal",
        concat(
            new String[] {"admin DTI", "hb", "retry h1", "deliver h1", "deliver r1", "toIdle"},
            new String[] {"hb", "deliver h2", "flush", "admin RECOM", "hb", "lose h3"},
            new String[] {"deliver h1", "flush"}));
    // The report call gives up, the worker recommissions, then the report lands.
    s.put(
        "K3-report-stalls-past-recommission",
        concat(
            new String[] {"admin DTI", "hb", "deliver h1", "giveup r1", "toIdle", "hb"},
            new String[] {"deliver h2", "flush", "admin RECOM", "hb", "deliver h3", "hb"},
            new String[] {"deliver h4", "flush", "deliver r1", "hb", "deliver h5", "flush"}));
    // A Normal heartbeat is built, a local drain reports, then the Normal is sent and applied.
    s.put(
        "N1-stale-normal-erases-local-drain",
        concat(
            DRAIN_TO_IDLE,
            new String[] {"flush", "admin RECOM", "hb", "deliver h3", "flush", "build", "rest"},
            new String[] {"deliver r2", "retry h4", "deliver h4", "flush"}));
    // A copy of the Idle heartbeat that carried Recommission lands after a new
    // DecommissionThenIdle.
    s.put(
        "N2-stale-idle-completes-new-decommission",
        concat(
            DRAIN_TO_IDLE,
            new String[] {"flush", "admin RECOM", "hb", "retry h3", "deliver h3", "hb"},
            new String[] {"deliver h4", "flush", "admin DTI", "deliver h3", "flush"}));
    // The old process's report lands after the new process registered.
    s.put(
        "I5-old-process-report-after-register",
        new String[] {
          "admin DTI", "hb", "deliver h1", "restart", "deliver r1", "hb", "deliver h2"
        });
    // The master expires a draining worker, which registers again and must report again.
    s.put(
        "H5-reregister-while-draining",
        concat(DRAIN_TO_IDLE, new String[] {"flush", "expire", "hb", "deliver h3", "flush"}));
    // A Recommission to a one-way draining worker completes the event, membership stays.
    s.put(
        "H4-recommission-to-one-way-drain",
        concat(
            new String[] {"rest", "deliver r1", "admin RECOM", "hb", "deliver h1", "flush"},
            new String[] {"hb", "deliver h2", "flush"}));
    return s;
  }

  /** Cases that need a replicated log. */
  static Map<String, String[]> haCases() {
    Map<String, String[]> s = new LinkedHashMap<>();
    // A Recommission written by an old leader (no marker) replays on two replicas.
    s.put(
        "R5-legacy-event-two-replicas",
        concat(
            DRAIN_TO_IDLE,
            new String[] {"flush", "catchup", "admin LEGACY_RECOM", "hb", "deliver h3", "hb"},
            new String[] {"deliver h4", "flush", "apply 1", "catchup"}));
    // The worker processed a stamped Recommission, then the admin issues DecommissionThenIdle and,
    // with generations turned off, an unstamped Recommission. The stamped one stays pending, so the
    // Normal heartbeat still takes the worker off the list.
    s.put(
        "unstamped-recommission-keeps-pending",
        concat(
            DRAIN_TO_IDLE,
            new String[] {"flush", "admin RECOM", "hb", "deliver h3", "flush", "admin DTI"},
            new String[] {"generation false", "admin RECOM", "hb", "deliver h4", "flush"}));
    // A follower installs a snapshot with fences, becomes leader, and a late report lands.
    s.put(
        "snapshot-restore-keeps-fence",
        concat(
            new String[] {"admin DTI", "hb", "deliver h1", "retry r1", "deliver r1", "toIdle"},
            new String[] {"hb", "deliver h2", "flush", "admin RECOM", "hb", "deliver h3", "hb"},
            new String[] {"deliver h4", "flush", "snapshot 1", "leader", "deliver r1", "hb"},
            new String[] {"deliver h5", "flush"}));
    return s;
  }

  /** Upgrade cases on two HA replicas. */
  static Map<String, String[]> upgradeCases() {
    Map<String, String[]> s = new LinkedHashMap<>();
    // Generation off during the rolling upgrade, a follower installs a snapshot an old master
    // wrote, then generations are enabled and the worker is recommissioned.
    s.put(
        "old-snapshot-then-enable",
        concat(
            new String[] {"generation false"},
            DRAIN_TO_IDLE,
            new String[] {"flush", "oldsnapshot 1", "generation true", "admin RECOM", "hb"},
            new String[] {"deliver h3", "hb", "deliver h4", "flush", "catchup"}));
    return s;
  }

  static void runCases(Config config, Map<String, String[]> cases) {
    for (Map.Entry<String, String[]> e : cases.entrySet()) {
      runScenario(config, e.getKey(), e.getValue());
    }
  }

  static String failures(Config config) {
    StringBuilder sb = new StringBuilder();
    synchronized (REPORTS) {
      for (Report rep : REPORTS.values()) {
        if (!rep.config.startsWith(config.name)) {
          continue;
        }
        // Named cases assert their own results.
        if (rep.scenarios.isEmpty() && rep.total() > 0) {
          sb.append(rep.config).append(": ").append(rep.counts).append('\n');
          for (List<String> ex : rep.examples.values()) {
            sb.append("  ").append(ex.get(0)).append('\n');
          }
        }
      }
    }
    return sb.toString();
  }

  // ---------------------------------------------------------------------------------------------
  // Tests
  // ---------------------------------------------------------------------------------------------

  @Test
  public void namedCasesHoldUnderGenerations() {
    StringBuilder sb = new StringBuilder();
    for (Config c : G) {
      Map<String, String[]> strict = new LinkedHashMap<>(cases());
      if (c.replicas > 1) {
        Map<String, String[]> ha = haCases();
        // A legacy Recommission keeps main's rules, so only replica agreement is required.
        String r5 = "R5-legacy-event-two-replicas";
        for (String v : runScenario(c, r5, ha.remove(r5))) {
          if (v.startsWith("I3")) {
            sb.append(c.name).append(' ').append(r5).append(": ").append(v).append('\n');
          }
        }
        strict.putAll(ha);
        if (!c.batching) {
          strict.putAll(upgradeCases());
        }
      }
      for (Map.Entry<String, String[]> e : strict.entrySet()) {
        for (String v : runScenario(c, e.getKey(), e.getValue())) {
          sb.append(c.name).append(' ').append(e.getKey()).append(": ").append(v).append('\n');
        }
      }
    }
    Assert.assertEquals("", sb.toString());
  }

  @Test
  public void namedCasesFailUnderMainRules() {
    // Main's rules come back for a worker that sends no echo, and for HA with generations off.
    assertFail(
        LEGACY_WORKER_HA,
        "recommission-clears-membership",
        "R3-pre-drain-normal-consumes-recommission",
        "N2-stale-idle-completes-new-decommission",
        "I5-old-process-report-after-register",
        "H5-reregister-while-draining");
    // An upgraded worker still reports again after registering while draining.
    assertFail(
        GENERATION_OFF_HA,
        "recommission-clears-membership",
        "R3-pre-drain-normal-consumes-recommission",
        "N2-stale-idle-completes-new-decommission",
        "I5-old-process-report-after-register");
  }

  static void assertFail(Config config, String... names) {
    Map<String, String[]> cases = cases();
    for (String name : names) {
      Assert.assertFalse(
          config.name + " " + name + " should fail under main's rules",
          runScenario(config, name, cases.get(name)).isEmpty());
    }
  }

  @Test
  public void staleNormalAfterDrainKeepsMembership() {
    // The worker processed the Recommission and drained again. Its Normal heartbeat from between
    // times out, then lands after a heartbeat that showed the new drain, before the new report.
    String[] localDrain =
        concat(
            DRAIN_TO_IDLE,
            new String[] {"flush", "admin RECOM", "hb", "deliver h3", "flush", "hb", "giveup h4"},
            new String[] {"rest", "hb", "deliver h5", "flush", "deliver h4", "flush", "catchup"});
    StringBuilder sb = new StringBuilder();
    for (Config c : G) {
      sb.append(staleNormalViolations(c, "local-drain", localDrain));
    }
    // The aggregator keeps only the newest heartbeat, so the drain heartbeat can replace the
    // Normal one that carried DecommissionThenIdle.
    String[] adminDrain =
        concat(
            DRAIN_TO_IDLE,
            new String[] {"flush", "admin RECOM", "hb", "deliver h3", "flush", "hb", "retry h4"},
            new String[] {"deliver h4", "admin DTI", "hb", "deliver h5", "giveup r2", "hb"},
            new String[] {"deliver h6", "flush", "deliver h4", "flush", "catchup"});
    sb.append(staleNormalViolations(G_HA_BATCH, "admin-drain", adminDrain));
    Assert.assertEquals("", sb.toString());
  }

  /** Runs the steps, checks every replica still lists the draining worker, then the tail. */
  static String staleNormalViolations(Config config, String name, String[] actions) {
    Limits limits = new Limits();
    limits.maxAdmin = Integer.MAX_VALUE;
    limits.maxHb = Integer.MAX_VALUE;
    limits.maxSends = Integer.MAX_VALUE;
    Run run = config.newRun(limits);
    StringBuilder sb = new StringBuilder();
    try {
      for (String a : actions) {
        if ((a.equals("flush") && !config.batching)
            || (a.equals("catchup") && config.replicas == 1)) {
          continue;
        }
        run.step(a);
      }
      for (int r = 0; r < config.replicas; r++) {
        if (!run.master.member(r)) {
          sb.append(config.name).append(' ').append(name).append(": replica ").append(r);
          sb.append(" dropped the draining worker\n");
        }
      }
      run.tail();
    } finally {
      run.close();
    }
    for (String v : run.violations) {
      sb.append(config.name).append(' ').append(name).append(": ").append(v).append('\n');
    }
    return sb.toString();
  }

  @Test
  public void mixedVersionMastersNeedGenerationOff() {
    // Replica 1 runs a master from before generations. With generations on, the new leader's
    // marked Recommission gets a generation on replica 0 and none on replica 1, and they disagree.
    String[] recommission =
        concat(
            DRAIN_TO_IDLE,
            new String[] {"admin RECOM", "hb", "deliver h3", "hb", "deliver h4", "catchup"});
    Config on =
        new Config(
            "mixed-version/generation-on",
            false,
            v -> new RealHa(false, 2, Collections.singleton(1), true));
    Assert.assertTrue(
        runScenario(on, "mixed-recommission", recommission).stream()
            .anyMatch(v -> v.startsWith("I3")));
    // With generations off, both replicas apply main's rules and agree.
    Config off =
        new Config(
            "mixed-version/generation-off",
            false,
            v -> new RealHa(false, 2, Collections.singleton(1), false));
    Assert.assertTrue(
        runScenario(off, "mixed-recommission", recommission).stream()
            .noneMatch(v -> v.startsWith("I3")));
  }

  @Test
  public void exploreUnderGenerations() {
    for (Config c : G) {
      exploreAll(c);
    }
    StringBuilder sb = new StringBuilder();
    for (Config c : G) {
      sb.append(failures(c));
    }
    Assert.assertEquals("", sb.toString());
  }

  @AfterClass
  public static void writeReport() throws Exception {
    File out = new File("target/decommission-reordering-report.txt");
    // An IDE may run the suite from a directory that has no target yet.
    out.getParentFile().mkdirs();
    try (PrintWriter pw =
        new PrintWriter(
            new OutputStreamWriter(new FileOutputStream(out), StandardCharsets.UTF_8))) {
      pw.println(
          "depth=" + DEPTH + " walks=" + WALKS + " walkLength=" + WALK_LENGTH + " seed=" + SEED);
      for (Report rep : REPORTS.values()) {
        pw.println();
        pw.println("== " + rep.config);
        pw.println(
            "schedules="
                + rep.schedules
                + " steps="
                + rep.steps
                + " violating schedules by invariant="
                + rep.counts);
        for (Map.Entry<String, String> s : rep.scenarios.entrySet()) {
          pw.println("  case " + s.getKey() + ": " + s.getValue());
        }
        for (Map.Entry<String, List<String>> e : rep.examples.entrySet()) {
          pw.println("  " + e.getKey() + " shortest examples:");
          for (String ex : e.getValue()) {
            pw.println("    " + ex);
          }
        }
      }
    }
    System.out.println("Reordering report: " + out.getAbsolutePath());
  }
}
