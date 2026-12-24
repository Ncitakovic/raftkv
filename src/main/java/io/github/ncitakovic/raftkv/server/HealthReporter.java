package io.github.ncitakovic.raftkv.server;

import io.github.ncitakovic.raftkv.raft.RaftStatus;
import io.github.ncitakovic.raftkv.raft.StatusListener;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.protobuf.services.HealthStatusManager;
import java.util.Objects;

/**
 * Keeps the gRPC health services in step with the Raft node, for Kubernetes' probes:
 *
 * <ul>
 *   <li>{@value #LIVENESS} (the server as a whole): {@code SERVING} from {@link #serverStarted()}
 *       while the node runs. A node that stopped after an error it cannot recover from (fail-stop)
 *       turns {@code NOT_SERVING}, so it gets restarted. It does not depend on Raft otherwise: a
 *       partitioned node is alive, and restarting it would not help.
 *   <li>{@value #READINESS}: {@code SERVING} only while the node is the leader or knows the leader of
 *       its current term, that is, while it is part of a working cluster. A node that has just
 *       started, is campaigning, or has moved to a newer term without hearing its leader is not
 *       ready. A rolling update waits for it, and a PodDisruptionBudget does not count it.
 * </ul>
 */
public final class HealthReporter implements StatusListener {

    /** The service name of the liveness check: the empty name, i.e. the whole server. */
    public static final String LIVENESS = "";
    /** The service name of the readiness check. */
    public static final String READINESS = "raftkv-quorum";

    private final HealthStatusManager health;
    private boolean stopped; // guarded by this

    public HealthReporter(HealthStatusManager health) {
        this.health = Objects.requireNonNull(health, "health");
        health.setStatus(LIVENESS, ServingStatus.NOT_SERVING);
        health.setStatus(READINESS, ServingStatus.NOT_SERVING);
    }

    /**
     * The servers are listening: the process is alive, unless the node has already stopped. This is
     * called on the main thread, and a node that fails while it starts (e.g. on an unreadable
     * snapshot) may stop on the Raft thread first; it must stay {@code NOT_SERVING}.
     */
    public synchronized void serverStarted() {
        if (!stopped) {
            health.setStatus(LIVENESS, ServingStatus.SERVING);
        }
    }

    /** Whether a node with this status is part of a working cluster. */
    static boolean ready(RaftStatus status) {
        return status.leaderId().isPresent();
    }

    @Override
    public void statusChanged(RaftStatus status) {
        health.setStatus(READINESS, ready(status) ? ServingStatus.SERVING : ServingStatus.NOT_SERVING);
    }

    @Override
    public synchronized void stopped() {
        stopped = true;
        health.setStatus(READINESS, ServingStatus.NOT_SERVING);
        health.setStatus(LIVENESS, ServingStatus.NOT_SERVING);
    }
}
