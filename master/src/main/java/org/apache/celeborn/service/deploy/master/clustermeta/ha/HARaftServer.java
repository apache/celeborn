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

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import javax.annotation.Nullable;
import javax.net.ssl.KeyManager;
import javax.net.ssl.TrustManager;

import scala.Tuple2;

import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.InvalidProtocolBufferException;
import org.apache.ratis.RaftConfigKeys;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.grpc.GrpcTlsConfig;
import org.apache.ratis.netty.NettyConfigKeys;
import org.apache.ratis.proto.RaftProtos;
import org.apache.ratis.protocol.*;
import org.apache.ratis.protocol.exceptions.RaftException;
import org.apache.ratis.rpc.CallId;
import org.apache.ratis.rpc.RpcType;
import org.apache.ratis.rpc.SupportedRpcType;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.storage.RaftStorage.StartupOption;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.LifeCycle;
import org.apache.ratis.util.SizeInBytes;
import org.apache.ratis.util.TimeDuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.client.MasterClient;
import org.apache.celeborn.common.exception.CelebornRuntimeException;
import org.apache.celeborn.common.network.ssl.SSLFactory;
import org.apache.celeborn.common.rpc.RpcAddress;
import org.apache.celeborn.common.util.ThreadUtils;
import org.apache.celeborn.common.util.Utils;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos.ResourceResponse;

public class HARaftServer {
  public static final Logger LOG = LoggerFactory.getLogger(HARaftServer.class);

  public static final UUID CELEBORN_UUID =
      UUID.nameUUIDFromBytes("CELEBORN".getBytes(StandardCharsets.UTF_8));

  public static final RaftGroupId RAFT_GROUP_ID = RaftGroupId.valueOf(CELEBORN_UUID);

  public static final long REQUEST_TIMEOUT_MS = 60_000;

  private final MasterNode localNode;
  // The masters in this node's HA configuration, by node id.
  private final Map<String, MasterNode> configuredNodes;
  private final InetSocketAddress ratisAddr;
  private final String rpcEndpoint;
  private final String internalRpcEndpoint;
  private final RaftServer server;
  private final RaftGroup raftGroup;
  private final RaftPeerId raftPeerId;

  private final ClientId clientId = ClientId.randomId();

  private final MetaHandler metaHandler;

  private final StateMachine masterStateMachine;

  private final ScheduledExecutorService scheduledRoleChecker =
      ThreadUtils.newDaemonSingleThreadScheduledExecutor("master-ratis-role-checker");
  private long roleCheckIntervalMs;
  private final ReentrantReadWriteLock roleCheckLock = new ReentrantReadWriteLock();
  private Optional<RaftProtos.RaftPeerRole> cachedPeerRole = Optional.empty();
  private Optional<LeaderPeerEndpoints> cachedLeaderPeerRpcEndpoints = Optional.empty();

  private final CelebornConf conf;
  private final AtomicBoolean stopped = new AtomicBoolean(false);
  private final AtomicBoolean unexpectedCloseHandled = new AtomicBoolean(false);
  private volatile long workerTimeoutDeadline;
  private volatile long appTimeoutDeadline;

  public enum StepDownReason {
    LOG_FAILED("log_failed"),
    PROGRESS_STALL("progress_stall"),
    GRACEFUL_SHUTDOWN("graceful_shutdown");

    private final String label;

    StepDownReason(String label) {
      this.label = label;
    }

    public String label() {
      return label;
    }
  }

  @VisibleForTesting
  @FunctionalInterface
  public interface ClientRequestSubmitter {
    CompletableFuture<RaftClientReply> submit(RaftClientRequest request) throws IOException;
  }

  // Guard insertion order and empty-queue transitions with the same lock as progress checks.
  private long submitSeq;
  private final Map<Long, Long> pendingSubmits = new LinkedHashMap<>();
  private final AtomicLong submitTimeoutCount = new AtomicLong(0);
  private final EnumMap<StepDownReason, AtomicLong> stepDownCounts =
      new EnumMap<>(StepDownReason.class);

  private final long submitTimeoutMs;
  private final boolean leaderProgressCheckEnabled;
  private final long stallThresholdMs;
  private final long stepDownCooldownMs;
  private final int stepDownMaxPerWindow;
  private final long stepDownRateWindowMs;

  private final Object leaderProgressLock = new Object();
  private long lastObservedAppliedIndex = -1L;
  private long pendingSinceWithoutApplyProgressMs = -1L;
  private long lastProgressStepDownMs = -1L;
  private long lastFailedStepDownMs = -1L;
  private static final long STEP_DOWN_RETRY_MS = 5_000L;
  private static final long STALL_LOG_INTERVAL_MS = 60_000L;
  // Only accessed by the role checker.
  private long lastStallLogMs = -1L;
  private final Deque<Long> progressStepDownTimestamps = new ArrayDeque<>();
  private volatile boolean leaderStalled = false;
  private volatile String leaderStallReason = "";

  private volatile LongSupplier monotonicTimeMsSupplier =
      () -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
  private volatile LongSupplier appliedIndexSupplier;
  private volatile ClientRequestSubmitter clientRequestSubmitter;
  private volatile BooleanSupplier stepDownExecutor;

  private Runnable unexpectedCloseHandler =
      () -> {
        LOG.error("Exiting master process because the raft server was closed unexpectedly.");
        System.exit(1);
      };

  /**
   * Returns a Master Ratis server.
   *
   * @param conf configuration
   * @param localRaftPeerId raft peer id of this Ratis server
   * @param localNode local node of this Ratis server
   * @param configuredNodes the masters in this node's HA configuration, by node id
   * @param raftPeers peer nodes in the raft ring
   * @throws IOException
   */
  private HARaftServer(
      MetaHandler metaHandler,
      CelebornConf conf,
      RaftPeerId localRaftPeerId,
      MasterNode localNode,
      Map<String, MasterNode> configuredNodes,
      List<RaftPeer> raftPeers)
      throws IOException {
    this.metaHandler = metaHandler;
    this.localNode = localNode;
    this.configuredNodes = configuredNodes;
    this.ratisAddr = localNode.ratisAddr();
    this.rpcEndpoint = localNode.rpcEndpoint();
    this.internalRpcEndpoint = localNode.internalRpcEndpoint();
    this.raftPeerId = localRaftPeerId;
    this.raftGroup = RaftGroup.valueOf(RAFT_GROUP_ID, raftPeers);
    this.masterStateMachine = getStateMachine();
    this.conf = conf;
    // Read eagerly so that an invalid value fails startup instead of the first submission.
    this.submitTimeoutMs = conf.haMasterRatisRequestSubmitTimeoutMs();
    this.leaderProgressCheckEnabled = conf.haMasterRatisLeaderProgressCheckEnabled();
    this.stallThresholdMs = conf.haMasterRatisLeaderProgressStallThresholdMs();
    this.stepDownCooldownMs = conf.haMasterRatisLeaderStepDownCooldownMs();
    this.stepDownMaxPerWindow = conf.haMasterRatisLeaderStepDownMaxPerWindow();
    this.stepDownRateWindowMs = conf.haMasterRatisLeaderStepDownRateWindowMs();
    this.appliedIndexSupplier = () -> masterStateMachine.getLastAppliedTermIndex().getIndex();
    for (StepDownReason reason : StepDownReason.values()) {
      this.stepDownCounts.put(reason, new AtomicLong(0));
    }

    final RpcType rpc = SupportedRpcType.valueOfIgnoreCase(conf.haMasterRatisRpcType());
    RaftProperties serverProperties = newRaftProperties(conf, rpc);
    Parameters sslParameters =
        localNode.sslEnabled() ? configureSsl(conf, serverProperties, rpc) : null;
    setDeadlineTime(Integer.MAX_VALUE, Integer.MAX_VALUE); // for default
    this.server =
        RaftServer.newBuilder()
            .setServerId(this.raftPeerId)
            .setGroup(this.raftGroup)
            .setProperties(serverProperties)
            .setParameters(sslParameters)
            .setStateMachine(masterStateMachine)
            // RATIS-1677. Do not auto format RaftStorage in RECOVER.
            .setOption(StartupOption.valueOf(conf.haMasterRatisStorageStartupOption()))
            .build();

    StringBuilder raftPeersStr = new StringBuilder();
    for (RaftPeer peer : raftPeers) {
      raftPeersStr.append(", ").append(peer.getAddress());
    }
    LOG.info(
        "Ratis server started with GroupID: {} and Raft Peers: {}.",
        RAFT_GROUP_ID,
        raftPeersStr.substring(2));

    this.clientRequestSubmitter = this.server::submitClientRequestAsync;
    this.stepDownExecutor = this::executeStepDown;

    // Run a scheduler to check and update the server role on the leader periodically
    this.scheduledRoleChecker.scheduleWithFixedDelay(
        this::checkRoleAndProgress,
        roleCheckIntervalMs,
        roleCheckIntervalMs,
        TimeUnit.MILLISECONDS);
  }

  public static HARaftServer newMasterRatisServer(
      MetaHandler metaHandler, CelebornConf conf, MasterNode localNode, List<MasterNode> peerNodes)
      throws IOException {
    String nodeId = localNode.nodeId();
    RaftPeerId localRaftPeerId = RaftPeerId.getRaftPeerId(nodeId);

    InetSocketAddress ratisAddr = localNode.ratisAddr();
    RaftPeer localRaftPeer =
        RaftPeer.newBuilder()
            .setId(localRaftPeerId)
            .setAddress(ratisAddr)
            .setClientAddress(localNode.clientEndpoint())
            // We use admin address to host the internal rpc address
            .setAdminAddress(localNode.internalRpcEndpoint())
            .build();
    List<RaftPeer> raftPeers = new ArrayList<>();
    // Add this Ratis server to the Ratis ring
    raftPeers.add(localRaftPeer);
    peerNodes.forEach(
        peer -> {
          String peerNodeId = peer.nodeId();
          RaftPeerId raftPeerId = RaftPeerId.valueOf(peerNodeId);
          RaftPeer raftPeer;
          if (peer.isRatisHostUnresolved()) {
            raftPeer =
                RaftPeer.newBuilder()
                    .setId(raftPeerId)
                    .setAddress(peer.ratisEndpoint())
                    .setClientAddress(peer.clientEndpoint())
                    // We use admin address to host the internal rpc address
                    .setAdminAddress(peer.internalRpcEndpoint())
                    .build();
          } else {
            InetSocketAddress peerRatisAddr = peer.ratisAddr();
            raftPeer =
                RaftPeer.newBuilder()
                    .setId(raftPeerId)
                    .setAddress(peerRatisAddr)
                    .setClientAddress(peer.clientEndpoint())
                    // We use admin address to host the internal rpc address
                    .setAdminAddress(peer.internalRpcEndpoint())
                    .build();
          }

          // Add other nodes belonging to the same service to the Ratis ring
          raftPeers.add(raftPeer);
        });

    Map<String, MasterNode> configuredNodes = new HashMap<>();
    configuredNodes.put(nodeId, localNode);
    peerNodes.forEach(peer -> configuredNodes.put(peer.nodeId(), peer));

    return new HARaftServer(
        metaHandler, conf, localRaftPeerId, localNode, configuredNodes, raftPeers);
  }

  @VisibleForTesting
  void checkRoleAndProgress() {
    // An uncaught exception would cancel the periodic check.
    try {
      checkRaftServerState();
      // Pending submissions mean this node was the leader. Keep checking them even if a failed role
      // lookup cleared the cached role.
      if (checkCachedPeerRoleIsLeader() || getPendingSubmitCount() > 0) {
        updateServerRole();
        checkLeaderProgress();
      }
    } catch (Throwable t) {
      LOG.error("Failed to check Raft role and leader progress on {}.", server.getId(), t);
    }
  }

  public ResourceResponse submitRequest(ResourceProtos.ResourceRequest request)
      throws CelebornRuntimeException {
    return submitRequest(request, submitTimeoutMs);
  }

  /** @param timeoutMs maximum time to wait for the Ratis reply, 0 to wait indefinitely */
  ResourceResponse submitRequest(ResourceProtos.ResourceRequest request, long timeoutMs)
      throws CelebornRuntimeException {
    String requestId = request.getRequestId();
    Tuple2<String, Long> decoded = MasterClient.decodeRequestId(requestId);
    if (decoded == null) {
      throw new CelebornRuntimeException(
          "RequestId:" + requestId + " invalid, should be: uuid#callId.");
    }
    ClientId clientId = ClientId.valueOf(UUID.fromString(decoded._1));
    long callId = decoded._2;
    RaftClientRequest raftClientRequest =
        new RaftClientRequest.Builder()
            .setClientId(clientId)
            .setServerId(server.getId())
            .setGroupId(RAFT_GROUP_ID)
            .setCallId(callId)
            .setType(RaftClientRequest.writeRequestType())
            .setMessage(Message.valueOf(HAHelper.convertRequestToByteString(request)))
            .build();

    final long seq;
    synchronized (leaderProgressLock) {
      seq = ++submitSeq;
      pendingSubmits.put(seq, monotonicTimeMsSupplier.getAsLong());
    }

    CompletableFuture<RaftClientReply> future;
    try {
      future = clientRequestSubmitter.submit(raftClientRequest);
    } catch (Throwable ex) {
      removePendingSubmit(seq);
      throw new CelebornRuntimeException(ex.getMessage(), ex);
    }
    if (future == null) {
      removePendingSubmit(seq);
      throw new CelebornRuntimeException(
          "Ratis submitClientRequestAsync returned null future for request " + requestId);
    }
    future = future.whenComplete((reply, err) -> removePendingSubmit(seq));

    RaftClientReply raftClientReply;
    try {
      if (timeoutMs > 0) {
        raftClientReply = future.get(timeoutMs, TimeUnit.MILLISECONDS);
      } else {
        raftClientReply = future.get();
      }
    } catch (TimeoutException ex) {
      submitTimeoutCount.incrementAndGet();
      LOG.warn(
          "Timed out after {} ms waiting for Raft submitRequest {} (cmdType={}, "
              + "pendingSubmits={}, oldestPendingSubmitAgeMs={}).",
          timeoutMs,
          requestId,
          request.getCmdType(),
          getPendingSubmitCount(),
          getOldestPendingSubmitAgeMs());
      throw new CelebornRuntimeException(
          "Timed out after " + timeoutMs + " ms waiting for Raft submitRequest " + requestId, ex);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new CelebornRuntimeException(ex.getMessage(), ex);
    } catch (Exception ex) {
      throw new CelebornRuntimeException(ex.getMessage(), ex);
    }

    if (!raftClientReply.isSuccess()) {
      RaftException exception = raftClientReply.getException();
      throw new CelebornRuntimeException(
          exception == null ? "Encounter raft exception." : exception.getMessage());
    }

    try {
      byte[] bytes = raftClientReply.getMessage().getContent().toByteArray();
      return ResourceResponse.newBuilder(ResourceResponse.parseFrom(bytes)).build();
    } catch (InvalidProtocolBufferException ex) {
      throw new CelebornRuntimeException(ex.getMessage(), ex);
    }
  }

  /**
   * Start the Ratis server.
   *
   * @throws IOException
   */
  public void start() throws IOException {
    LOG.info(
        "Starting {} {} at port {}",
        getClass().getSimpleName(),
        server.getId(),
        ratisAddr.getPort());
    server.start();
  }

  public void stop() {
    stop(false);
  }

  public void stop(boolean transferLeadership) {
    if (!stopped.compareAndSet(false, true)) {
      LOG.info("Raft server {} already stopped.", server.getId());
      return;
    }
    try {
      if (transferLeadership && isLeader()) {
        LOG.info(
            "This node {} is the Raft leader. Transferring leadership before shutdown.",
            server.getId());
        long startTime = System.currentTimeMillis();
        boolean success = stepDown(StepDownReason.GRACEFUL_SHUTDOWN);
        long elapsed = System.currentTimeMillis() - startTime;
        if (success) {
          LOG.info("Successfully transferred leadership from {} in {}ms.", server.getId(), elapsed);
        } else {
          LOG.warn(
              "Leadership transfer from {} failed after {}ms. "
                  + "Proceeding with shutdown anyway.",
              server.getId(),
              elapsed);
        }
      }
      server.close();
      LOG.info("Raft server {} closed.", server.getId());
    } catch (IOException e) {
      stopped.set(false);
      LOG.error("Error while stopping Raft server {}.", server.getId(), e);
      throw new RuntimeException(e);
    }
  }

  @VisibleForTesting
  void checkRaftServerState() {
    if (stopped.get() || unexpectedCloseHandled.get()) {
      return;
    }
    handleRaftServerState(server.getLifeCycleState());
  }

  @VisibleForTesting
  void handleRaftServerState(LifeCycle.State state) {
    // Recheck stopped after the lifecycle state was observed: a concurrent stop() may
    // have set stopped and closed the server in between. Treating an intentional
    // shutdown as an unexpected close would exit the process as a failure and trigger
    // a spurious restart under a restart-on-failure supervisor.
    if (stopped.get() || unexpectedCloseHandled.get()) {
      return;
    }
    if ((state == LifeCycle.State.CLOSED || state == LifeCycle.State.EXCEPTION)
        && unexpectedCloseHandled.compareAndSet(false, true)) {
      LOG.error(
          "Raft server {} was closed unexpectedly (state {}), e.g. by the Ratis "
              + "JvmPauseMonitor after a long JVM pause. Action: {}.",
          server.getId(),
          state,
          conf.haMasterRatisUnexpectedCloseAction());
      onUnexpectedRaftServerClose();
    }
  }

  void onUnexpectedRaftServerClose() {
    if ("exit".equals(conf.haMasterRatisUnexpectedCloseAction())) {
      unexpectedCloseHandler.run();
    }
  }

  @VisibleForTesting
  void setUnexpectedCloseHandler(Runnable handler) {
    this.unexpectedCloseHandler = handler;
  }

  private RaftProperties newRaftProperties(CelebornConf conf, RpcType rpc) {
    final RaftProperties properties = new RaftProperties();
    // Set RPC type
    RaftConfigKeys.Rpc.setType(properties, rpc);

    // Set the ratis port number
    if (rpc == SupportedRpcType.GRPC) {
      GrpcConfigKeys.Server.setPort(properties, ratisAddr.getPort());
    } else if (rpc == SupportedRpcType.NETTY) {
      NettyConfigKeys.Server.setPort(properties, ratisAddr.getPort());
    }

    // Set Ratis storage directory
    String storageDir = conf.haMasterRatisStorageDir();
    RaftServerConfigKeys.setStorageDir(properties, Collections.singletonList(new File(storageDir)));

    // Set RAFT segment size
    long raftSegmentSize = conf.haMasterRatisLogSegmentSizeMax();
    RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf(raftSegmentSize));
    RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);

    // Set RAFT segment pre-allocated size
    long raftSegmentPreallocatedSize = conf.haMasterRatisLogPreallocatedSize();
    long raftSegmentWriteBufferSize = conf.haMasterRatisLogWriteBufferSize();
    int logAppenderQueueNumElements = conf.haMasterRatisLogAppenderQueueNumElements();
    long logAppenderQueueByteLimit = conf.haMasterRatisLogAppenderQueueBytesLimit();
    // RATIS-589. Eliminate buffer copying in SegmentedRaftLogOutputStream.
    // 4 bytes (serialized size) + logAppenderQueueByteLimit + 4 bytes (checksum)
    if (raftSegmentWriteBufferSize < logAppenderQueueByteLimit + 8) {
      throw new IllegalArgumentException(
          CelebornConf.HA_MASTER_RATIS_LOG_WRITE_BUFFER_SIZE().key()
              + " (= "
              + raftSegmentWriteBufferSize
              + ") is less than "
              + CelebornConf.HA_MASTER_RATIS_LOG_APPENDER_QUEUE_BYTE_LIMIT().key()
              + " + 8 (= "
              + (logAppenderQueueByteLimit + 8)
              + ")");
    }
    boolean shouldInstallSnapshot = conf.haMasterRatisLogInstallSnapshotEnabled();
    RaftServerConfigKeys.Log.Appender.setBufferElementLimit(
        properties, logAppenderQueueNumElements);
    RaftServerConfigKeys.Log.Appender.setBufferByteLimit(
        properties, SizeInBytes.valueOf(logAppenderQueueByteLimit));
    RaftServerConfigKeys.Log.setPreallocatedSize(
        properties, SizeInBytes.valueOf(raftSegmentPreallocatedSize));
    RaftServerConfigKeys.Log.setWriteBufferSize(
        properties, SizeInBytes.valueOf(raftSegmentWriteBufferSize));
    RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(properties, shouldInstallSnapshot);
    int logPurgeGap = conf.haMasterRatisLogPurgeGap();
    RaftServerConfigKeys.Log.setPurgeGap(properties, logPurgeGap);

    // For grpc set the maximum message size
    // RATIS-2135. The leader keeps sending inconsistent entries repeatedly to followers.
    // raft.grpc.message.size.max must be 1m larger than raft.server.log.appender.buffer.byte-limit
    GrpcConfigKeys.setMessageSizeMax(
        properties, SizeInBytes.valueOf(logAppenderQueueByteLimit + SizeInBytes.ONE_MB.getSize()));

    // Set the server request timeout
    TimeDuration serverRequestTimeout =
        TimeDuration.valueOf(conf.haMasterRatisRpcRequestTimeout(), TimeUnit.SECONDS);
    RaftServerConfigKeys.Rpc.setRequestTimeout(properties, serverRequestTimeout);

    // Set the threshold for JvmPauseMonitor to close the local raft server
    RaftServerConfigKeys.setCloseThreshold(
        properties, TimeDuration.valueOf(conf.haMasterRatisCloseThreshold(), TimeUnit.SECONDS));

    // Set timeout for server retry cache entry
    TimeDuration retryCacheExpiryTime =
        TimeDuration.valueOf(conf.haMasterRatisRetryCacheExpiryTime(), TimeUnit.SECONDS);
    RaftServerConfigKeys.RetryCache.setExpiryTime(properties, retryCacheExpiryTime);

    // Set the server min and max timeout
    TimeDuration rpcTimeoutMin =
        TimeDuration.valueOf(conf.haMasterRatisRpcTimeoutMin(), TimeUnit.SECONDS);
    TimeDuration rpcTimeoutMax =
        TimeDuration.valueOf(conf.haMasterRatisRpcTimeoutMax(), TimeUnit.SECONDS);
    RaftServerConfigKeys.Rpc.setTimeoutMin(properties, rpcTimeoutMin);
    RaftServerConfigKeys.Rpc.setTimeoutMax(properties, rpcTimeoutMax);

    TimeDuration firstElectionTimeoutMin =
        TimeDuration.valueOf(conf.haMasterRatisFirstElectionTimeoutMin(), TimeUnit.SECONDS);
    TimeDuration firstElectionTimeoutMax =
        TimeDuration.valueOf(conf.haMasterRatisFirstElectionTimeoutMax(), TimeUnit.SECONDS);
    RaftServerConfigKeys.Rpc.setFirstElectionTimeoutMin(properties, firstElectionTimeoutMin);
    RaftServerConfigKeys.Rpc.setFirstElectionTimeoutMax(properties, firstElectionTimeoutMax);

    boolean leaderElectionMemberMajorityAdd = conf.hasMasterRatisLeaderElectionMemberMajorityAdd();
    RaftServerConfigKeys.LeaderElection.setMemberMajorityAdd(
        properties, leaderElectionMemberMajorityAdd);

    // Set the rpc client timeout
    TimeDuration clientRpcTimeout =
        TimeDuration.valueOf(conf.haMasterRatisClientRpcTimeout(), TimeUnit.SECONDS);
    TimeDuration clientRpcWatchTimeout =
        TimeDuration.valueOf(conf.haMasterRatisClientRpcWatchTimeout(), TimeUnit.SECONDS);
    RaftClientConfigKeys.Rpc.setRequestTimeout(properties, clientRpcTimeout);
    RaftClientConfigKeys.Rpc.setWatchRequestTimeout(properties, clientRpcWatchTimeout);

    // Set the number of maximum cached segments
    RaftServerConfigKeys.Log.setSegmentCacheNumMax(properties, 2);

    TimeDuration noLeaderTimeout =
        TimeDuration.valueOf(conf.haMasterRatisNotificationNoLeaderTimeout(), TimeUnit.SECONDS);
    RaftServerConfigKeys.Notification.setNoLeaderTimeout(properties, noLeaderTimeout);
    TimeDuration slownessTimeout =
        TimeDuration.valueOf(conf.haMasterRatisRpcSlownessTimeout(), TimeUnit.SECONDS);
    RaftServerConfigKeys.Rpc.setSlownessTimeout(properties, slownessTimeout);

    // Set role checker time
    this.roleCheckIntervalMs = conf.haMasterRatisRoleCheckInterval();

    // snapshot retention
    int numSnapshotRetentionFileNum = conf.haMasterRatisSnapshotRetentionFileNum();
    RaftServerConfigKeys.Snapshot.setRetentionFileNum(properties, numSnapshotRetentionFileNum);

    // snapshot interval
    RaftServerConfigKeys.Snapshot.setAutoTriggerEnabled(
        properties, conf.haMasterRatisSnapshotAutoTriggerEnabled());

    long snapshotAutoTriggerThreshold = conf.haMasterRatisSnapshotAutoTriggerThreshold();
    RaftServerConfigKeys.Snapshot.setAutoTriggerThreshold(properties, snapshotAutoTriggerThreshold);

    for (Map.Entry<String, String> ratisEntry : conf.haRatisCustomConfigs().entrySet()) {
      properties.set(ratisEntry.getKey().replace("celeborn.ratis.", ""), ratisEntry.getValue());
    }

    // The dedicated config takes precedence over the celeborn.ratis.raft.server.close.threshold
    // passthrough above when explicitly set; otherwise the passthrough (if any) still applies.
    if (conf.contains(CelebornConf.HA_MASTER_RATIS_CLOSE_THRESHOLD().key())) {
      if (conf.haRatisCustomConfigs().containsKey("celeborn.ratis.raft.server.close.threshold")) {
        LOG.warn(
            "Both {} and celeborn.ratis.raft.server.close.threshold are set; "
                + "the dedicated config takes precedence.",
            CelebornConf.HA_MASTER_RATIS_CLOSE_THRESHOLD().key());
      }
      RaftServerConfigKeys.setCloseThreshold(
          properties, TimeDuration.valueOf(conf.haMasterRatisCloseThreshold(), TimeUnit.SECONDS));
    }

    return properties;
  }

  private Parameters configureSsl(CelebornConf conf, RaftProperties properties, RpcType rpc) {

    if (rpc != SupportedRpcType.GRPC) {
      LOG.error(
          "SSL has been disabled for Raft communication between masters. "
              + "This is only supported when ratis is configured with GRPC");
      return null;
    }

    // This is used only for querying state after initialization - not actual SSL
    // also why nThreads does not matter
    SSLFactory factory =
        SSLFactory.createSslFactory(
            Utils.fromCelebornConf(conf, MasterClusterInfo.ratisSslModule(conf), 1));

    assert (null != factory);
    assert (factory.hasKeyManagers());
    assert (!factory.getTrustManagers().isEmpty());

    TrustManager trustManager = factory.getTrustManagers().get(0);
    KeyManager keyManager = factory.getKeyManagers().get(0);

    Parameters params = new Parameters();
    GrpcConfigKeys.TLS.setEnabled(properties, true);
    GrpcConfigKeys.TLS.setConf(params, new GrpcTlsConfig(keyManager, trustManager, true));

    LOG.info("SSL enabled for ratis communication between masters");

    return params;
  }

  private StateMachine getStateMachine() {
    StateMachine stateMachine = new StateMachine(this);
    stateMachine.setRaftGroupId(RAFT_GROUP_ID);
    return stateMachine;
  }

  public MetaHandler getMetaHandler() {
    return metaHandler;
  }

  @VisibleForTesting
  public LifeCycle.State getServerState() {
    return server.getLifeCycleState();
  }

  public RaftGroup getRaftGroup() {
    return this.raftGroup;
  }

  public StateMachine getMasterStateMachine() {
    return this.masterStateMachine;
  }

  /**
   * Check the cached leader status.
   *
   * @return true if cached role is Leader, false otherwise.
   */
  private boolean checkCachedPeerRoleIsLeader() {
    this.roleCheckLock.readLock().lock();
    try {
      return cachedPeerRole.isPresent() && cachedPeerRole.get() == RaftProtos.RaftPeerRole.LEADER;
    } finally {
      this.roleCheckLock.readLock().unlock();
    }
  }

  /**
   * Check if the current node is the leader node.
   *
   * @return true if Leader, false otherwise.
   */
  public boolean isLeader() {
    if (checkCachedPeerRoleIsLeader()) {
      return true;
    }

    // Get the server role from ratis server and update the cached values.
    updateServerRole();

    // After updating the server role, check and return if leader or not.
    return checkCachedPeerRoleIsLeader();
  }

  /**
   * Get the suggested leader peer id.
   *
   * @return RaftPeerId of the suggested leader node - {@code Optional<LeaderPeerEndpoints>}
   */
  public Optional<LeaderPeerEndpoints> getCachedLeaderPeerRpcEndpoint() {
    this.roleCheckLock.readLock().lock();
    try {
      return cachedLeaderPeerRpcEndpoints;
    } finally {
      this.roleCheckLock.readLock().unlock();
    }
  }

  /**
   * Get the group info (peer role and leader peer id) from Ratis server and update the server role.
   */
  public void updateServerRole() {
    LifeCycle.State state = server.getLifeCycleState();
    if (state != LifeCycle.State.RUNNING) {
      // Only log on role change to avoid flooding logs on every metrics scrape.
      if (cachedPeerRole.isPresent()) {
        LOG.warn(
            "Raft server {} is not RUNNING (state {}). Setting cached role to UNRECOGNIZED "
                + "and resetting leader info.",
            server.getId(),
            state);
      }
      setServerRole(null, null, null);
      return;
    }
    try {
      GroupInfoReply groupInfo = getGroupInfo();
      RaftProtos.RoleInfoProto roleInfoProto = groupInfo.getRoleInfoProto();
      RaftProtos.RaftPeerRole thisNodeRole = roleInfoProto.getRole();
      Tuple2<String, String> leaderPeerRpcEndpoint = null;
      Tuple2<String, String> leaderPeerInternalRpcEndpoint = null;
      if (thisNodeRole.equals(RaftProtos.RaftPeerRole.LEADER)) {
        // Current Node always uses original rpcEndpoint/internalRpcEndpoint, as if something wrong
        // they would never return to client.
        setServerRole(
            thisNodeRole,
            Tuple2.apply(this.rpcEndpoint, this.rpcEndpoint),
            Tuple2.apply(this.internalRpcEndpoint, this.internalRpcEndpoint));
      } else if (thisNodeRole.equals(RaftProtos.RaftPeerRole.FOLLOWER)) {
        ByteString leaderNodeId = roleInfoProto.getFollowerInfo().getLeaderInfo().getId().getId();
        // There may be a chance, here we get leaderNodeId as null. For
        // example, in 3 node Ratis, if 2 nodes are down, there will
        // be no leader.
        if (leaderNodeId != null && !leaderNodeId.isEmpty()) {
          RaftProtos.RaftPeerProto leaderPeer =
              roleInfoProto.getFollowerInfo().getLeaderInfo().getId();
          MasterNode leaderNode =
              currentConfiguredNode(
                  configuredNodes, leaderNodeId.toStringUtf8(), leaderPeer.getAddress());
          leaderPeerRpcEndpoint =
              leaderClientEndpointPair(conf, leaderNode, leaderPeer.getClientAddress());
          leaderPeerInternalRpcEndpoint =
              leaderInternalEndpointPair(
                  conf, leaderNode, leaderPeer.getAdminAddress(), leaderPeer.getClientAddress());
        }

        setServerRole(thisNodeRole, leaderPeerRpcEndpoint, leaderPeerInternalRpcEndpoint);

      } else {
        setServerRole(thisNodeRole, null, null);
      }
    } catch (IOException e) {
      LOG.error(
          "Failed to retrieve RaftPeerRole. Setting cached role to "
              + "{} and resetting leader info.",
          RaftProtos.RaftPeerRole.UNRECOGNIZED,
          e);
      setServerRole(null, null, null);
    }
  }

  /**
   * The configured node for the Raft member with this id, or null when this node's HA configuration
   * does not describe that member. The Ratis peer API can replace a peer under the same id at a new
   * address, so the configuration applies only while its Raft address matches the current member.
   */
  @VisibleForTesting
  @Nullable
  static MasterNode currentConfiguredNode(
      Map<String, MasterNode> configuredNodes, String nodeId, String raftAddress) {
    MasterNode node = configuredNodes.get(nodeId);
    if (node == null) {
      return null;
    }
    RpcAddress address = RpcAddress.fromHostAndPort(raftAddress);
    if (address.port() != node.ratisPort()) {
      return null;
    }
    if (address.host().equalsIgnoreCase(node.ratisHost())) {
      return node;
    }
    // Ratis stores the address with InetSocketAddress#getHostName, which can differ in form from
    // the configured host, e.g. a hostname for a configured IP.
    try {
      InetAddress raftHost = InetAddress.getByName(address.host());
      return raftHost.equals(InetAddress.getByName(node.ratisHost())) ? node : null;
    } catch (UnknownHostException e) {
      return null;
    }
  }

  /**
   * The (ip, host) pair suggested to clients as the leader's address. A leader in this node's HA
   * configuration is suggested from that configuration rather than from its Raft peer metadata: on
   * restart Ratis restores the persisted peer configuration, which keeps the addresses the group
   * was first started with even after client.host is added or removed. An explicitly configured
   * client.host is suggested as is, since it is an externally-reachable name (such as a gateway
   * hostname routed by SNI) that resolving to an IP would drop. A leader that is not configured,
   * such as a peer added through the Ratis API, is suggested from its peer metadata.
   */
  @VisibleForTesting
  static Tuple2<String, String> leaderClientEndpointPair(
      CelebornConf conf, @Nullable MasterNode leader, String clientAddress) {
    if (leader == null) {
      return Utils.addressToIpHostAddressPair(clientAddress);
    }
    if (conf.haMasterClientHostConfigured(leader.nodeId())) {
      String endpoint = leader.clientEndpoint();
      return Tuple2.apply(endpoint, endpoint);
    }
    return Utils.addressToIpHostAddressPair(leader.rpcEndpoint());
  }

  /**
   * The (ip, host) pair suggested to workers as the leader's internal address. A leader in this
   * node's HA configuration is suggested from that configuration (the internal port, or the rpc
   * port when the internal port is disabled), so the persisted Raft peer metadata cannot point
   * workers at a port the leader no longer listens on. A leader that is not configured is suggested
   * from its client address when the internal port is disabled, since workers then share the rpc
   * port, and otherwise from its admin address, which hosts the internal rpc address, falling back
   * to its client address when the admin address is absent: the peer-add API and Ratis shell allow
   * omitting it.
   */
  @VisibleForTesting
  static Tuple2<String, String> leaderInternalEndpointPair(
      CelebornConf conf, @Nullable MasterNode leader, String adminAddress, String clientAddress) {
    if (leader != null) {
      return Utils.addressToIpHostAddressPair(leader.internalRpcEndpoint());
    }
    if (!conf.internalPortEnabled() || adminAddress.isEmpty()) {
      return Utils.addressToIpHostAddressPair(clientAddress);
    }
    return Utils.addressToIpHostAddressPair(adminAddress);
  }

  /** Set the current server role and the leader peer rpc endpoint. */
  private void setServerRole(
      RaftProtos.RaftPeerRole currentRole,
      Tuple2<String, String> leaderPeerRpcEndpoint,
      Tuple2<String, String> leaderPeerInternalRpcEndpoint) {
    this.roleCheckLock.writeLock().lock();
    try {
      boolean leaderChanged = false;
      if (RaftProtos.RaftPeerRole.LEADER == currentRole && !checkCachedPeerRoleIsLeader()) {
        leaderChanged = true;
        resetLeaderProgressState();
        setDeadlineTime(conf.workerHeartbeatTimeout(), conf.appHeartbeatTimeoutMs());
      } else if (RaftProtos.RaftPeerRole.LEADER != currentRole && checkCachedPeerRoleIsLeader()) {
        leaderChanged = true;
        resetLeaderProgressState();
        setDeadlineTime(Integer.MAX_VALUE, Integer.MAX_VALUE); // for revoke
      }

      if (leaderChanged) {
        LOG.warn(
            "Raft Role changed, CurrentNode Role: {}, Leader: {}",
            currentRole,
            leaderPeerRpcEndpoint);
      }

      this.cachedPeerRole = Optional.ofNullable(currentRole);
      if (null != leaderPeerRpcEndpoint) {
        this.cachedLeaderPeerRpcEndpoints =
            Optional.of(
                new LeaderPeerEndpoints(leaderPeerRpcEndpoint, leaderPeerInternalRpcEndpoint));
      } else {
        this.cachedLeaderPeerRpcEndpoints = Optional.empty();
      }
    } finally {
      this.roleCheckLock.writeLock().unlock();
    }
  }

  public GroupInfoReply getGroupInfo() throws IOException {
    GroupInfoRequest groupInfoRequest =
        new GroupInfoRequest(clientId, raftPeerId, RAFT_GROUP_ID, CallId.getAndIncrement());
    return server.getGroupInfo(groupInfoRequest);
  }

  // Exposed for testing
  public InetAddress getRaftAddress() {
    return this.ratisAddr.getAddress();
  }

  public int getRaftPort() {
    return this.ratisAddr.getPort();
  }

  public String getRpcEndpoint() {
    return this.rpcEndpoint;
  }

  public String getInternalRpcEndpoint() {
    return this.internalRpcEndpoint;
  }

  private void removePendingSubmit(long seq) {
    synchronized (leaderProgressLock) {
      pendingSubmits.remove(seq);
      if (pendingSubmits.isEmpty()) {
        resetLeaderProgressState();
      }
    }
  }

  private void resetLeaderProgressState() {
    synchronized (leaderProgressLock) {
      lastObservedAppliedIndex = -1L;
      pendingSinceWithoutApplyProgressMs = -1L;
      clearLeaderStall();
    }
  }

  // Extend the deadlines before clearing the flag, so expiry never resumes on stale heartbeats.
  private void clearLeaderStall() {
    synchronized (leaderProgressLock) {
      if (leaderStalled) {
        setDeadlineTime(conf.workerHeartbeatTimeout(), conf.appHeartbeatTimeoutMs());
      }
      leaderStalled = false;
      leaderStallReason = "";
    }
  }

  @VisibleForTesting
  public void checkLeaderProgress() {
    if (stopped.get() || unexpectedCloseHandled.get()) {
      return;
    }
    // Read the role before taking leaderProgressLock: setServerRole takes the locks in that order.
    final boolean isActiveLeader =
        checkCachedPeerRoleIsLeader() && server.getLifeCycleState() == LifeCycle.State.RUNNING;
    if (!isActiveLeader) {
      resetLeaderProgressState();
    }

    final String stallReason;
    final String suppressedBy;
    final boolean logStall;
    synchronized (leaderProgressLock) {
      final long nowMs = monotonicTimeMsSupplier.getAsLong();
      stallReason = isActiveLeader ? detectLeaderStall(nowMs) : null;
      suppressedBy = stallReason == null ? null : stepDownSuppressedBy(nowMs);
      logStall =
          stallReason != null
              && (lastStallLogMs < 0L || nowMs - lastStallLogMs >= STALL_LOG_INTERVAL_MS);
      if (logStall) {
        lastStallLogMs = nowMs;
      }
    }

    // The role checker runs serially. Do not hold the progress lock across Ratis calls or logging,
    // and step down before logging, since the log file may be on the stalled disk.
    if (stallReason == null) {
      if (lastStallLogMs >= 0L) {
        lastStallLogMs = -1L;
        LOG.info("Raft leader progress stall on {} is over.", server.getId());
      }
    } else if (suppressedBy != null) {
      if (logStall) {
        LOG.warn("{}; not stepping down: {}.", stallReason, suppressedBy);
      }
    } else {
      boolean steppedDown = stepDown(StepDownReason.PROGRESS_STALL);
      synchronized (leaderProgressLock) {
        long completedMs = monotonicTimeMsSupplier.getAsLong();
        if (steppedDown) {
          lastProgressStepDownMs = completedMs;
          progressStepDownTimestamps.addLast(completedMs);
        } else {
          lastFailedStepDownMs = completedMs;
        }
      }
      if (steppedDown) {
        lastStallLogMs = -1L;
        updateServerRole();
      }
      LOG.warn("{}; leader step-down {}.", stallReason, steppedDown ? "succeeded" : "failed");
    }
  }

  /** Returns why the leader is stalled, or null if it is not. Requires leaderProgressLock. */
  private String detectLeaderStall(long nowMs) {
    if (pendingSubmits.isEmpty()) {
      return null;
    }
    final long oldestPendingAgeMs = getOldestPendingSubmitAgeMs(nowMs);
    final long appliedIndex = appliedIndexSupplier.getAsLong();
    if (appliedIndex != lastObservedAppliedIndex || pendingSinceWithoutApplyProgressMs < 0L) {
      lastObservedAppliedIndex = appliedIndex;
      pendingSinceWithoutApplyProgressMs = nowMs;
    }
    final long noApplyProgressMs = Math.max(0L, nowMs - pendingSinceWithoutApplyProgressMs);
    if (oldestPendingAgeMs < stallThresholdMs && noApplyProgressMs < stallThresholdMs) {
      clearLeaderStall();
      return null;
    }
    leaderStallReason =
        String.format(
            "Raft leader %s progress stalled: pendingSubmits=%d, "
                + "oldestPendingSubmitAgeMs=%d, noApplyProgressMs=%d, appliedIndex=%d "
                + "(thresholdMs=%d)",
            server.getId(),
            pendingSubmits.size(),
            oldestPendingAgeMs,
            noApplyProgressMs,
            appliedIndex,
            stallThresholdMs);
    leaderStalled = true;
    return leaderStallReason;
  }

  /** Returns what prevents a step-down now, or null if allowed. Requires leaderProgressLock. */
  private String stepDownSuppressedBy(long nowMs) {
    if (!leaderProgressCheckEnabled) {
      return "automatic step-down is disabled";
    }
    if (lastFailedStepDownMs >= 0L && nowMs - lastFailedStepDownMs < STEP_DOWN_RETRY_MS) {
      return "backing off after a failed step-down";
    }
    if (lastProgressStepDownMs >= 0L && nowMs - lastProgressStepDownMs < stepDownCooldownMs) {
      return "cooldown of " + stepDownCooldownMs + " ms has not elapsed";
    }
    while (!progressStepDownTimestamps.isEmpty()
        && nowMs - progressStepDownTimestamps.peekFirst() >= stepDownRateWindowMs) {
      progressStepDownTimestamps.pollFirst();
    }
    if (progressStepDownTimestamps.size() >= stepDownMaxPerWindow) {
      return stepDownMaxPerWindow + " step-downs reached within " + stepDownRateWindowMs + " ms";
    }
    return null;
  }

  boolean stepDown(StepDownReason reason) {
    boolean success = stepDownExecutor.getAsBoolean();
    if (success) {
      stepDownCounts.get(reason).incrementAndGet();
    }
    return success;
  }

  private boolean executeStepDown() {
    long timeoutMs = conf.haMasterGracefulShutdownTimeoutMs();
    try {
      TransferLeadershipRequest request =
          new TransferLeadershipRequest(
              clientId,
              server.getId(),
              raftGroup.getGroupId(),
              CallId.getAndIncrement(),
              null,
              timeoutMs);
      RaftClientReply reply = server.transferLeadership(request);
      if (reply.isSuccess()) {
        return true;
      }
      LOG.warn("Step down leader {} failed.", server.getId());
    } catch (Exception e) {
      LOG.warn("Step down leader {} failed.", server.getId(), e);
    }
    return false;
  }

  public int getPendingSubmitCount() {
    synchronized (leaderProgressLock) {
      return pendingSubmits.size();
    }
  }

  public long getOldestPendingSubmitAgeMs() {
    synchronized (leaderProgressLock) {
      return getOldestPendingSubmitAgeMs(monotonicTimeMsSupplier.getAsLong());
    }
  }

  private long getOldestPendingSubmitAgeMs(long nowMs) {
    if (pendingSubmits.isEmpty()) {
      return 0L;
    }
    return Math.max(0L, nowMs - pendingSubmits.values().iterator().next());
  }

  public long getSubmitTimeoutCount() {
    return submitTimeoutCount.get();
  }

  public long getStepDownCount(StepDownReason reason) {
    return stepDownCounts.get(reason).get();
  }

  public boolean isLeaderStalled() {
    return leaderStalled;
  }

  public boolean isLeaderProgressCheckEnabled() {
    return leaderProgressCheckEnabled;
  }

  public long getSubmitTimeoutMs() {
    return submitTimeoutMs;
  }

  public String getLeaderStallReason() {
    return leaderStallReason;
  }

  @VisibleForTesting
  public void setMonotonicTimeMsSupplier(LongSupplier supplier) {
    this.monotonicTimeMsSupplier = supplier;
  }

  @VisibleForTesting
  void setAppliedIndexSupplier(LongSupplier supplier) {
    this.appliedIndexSupplier = supplier;
  }

  @VisibleForTesting
  public void setClientRequestSubmitter(ClientRequestSubmitter submitter) {
    this.clientRequestSubmitter = submitter;
  }

  @VisibleForTesting
  public void setStepDownExecutor(BooleanSupplier executor) {
    this.stepDownExecutor = executor;
  }

  public void setDeadlineTime(long increaseWorkerTime, long increaseAppTime) {
    this.workerTimeoutDeadline = System.currentTimeMillis() + increaseWorkerTime;
    this.appTimeoutDeadline = System.currentTimeMillis() + increaseAppTime;
  }

  // Heartbeats are not applied while the leader is stalled, so nothing may expire until it
  // recovers.
  public long getWorkerTimeoutDeadline() {
    return leaderStalled ? Long.MAX_VALUE : workerTimeoutDeadline;
  }

  public long getAppTimeoutDeadline() {
    return leaderStalled ? Long.MAX_VALUE : appTimeoutDeadline;
  }

  public ClientId getClientId() {
    return clientId;
  }

  public RaftServer getServer() {
    return server;
  }

  public RaftGroupId getGroupId() {
    return raftGroup.getGroupId();
  }

  public long getLastCommittedIndex() throws IOException {
    return server.getDivision(raftGroup.getGroupId()).getRaftLog().getLastCommittedIndex();
  }

  public String getLocalAddress() {
    return localNode.ratisEndpoint();
  }

  public static class LeaderPeerEndpoints {
    // the rpcEndpoints Tuple2 (ip:port, host:port)
    public final Tuple2<String, String> rpcEndpoints;

    // the rpcInternalEndpoints Tuple2 (ip:port, host:port)
    public final Tuple2<String, String> rpcInternalEndpoints;

    public LeaderPeerEndpoints(
        Tuple2<String, String> rpcEndpoints, Tuple2<String, String> rpcInternalEndpoints) {
      this.rpcEndpoints = rpcEndpoints;
      this.rpcInternalEndpoints = rpcInternalEndpoints;
    }
  }
}
