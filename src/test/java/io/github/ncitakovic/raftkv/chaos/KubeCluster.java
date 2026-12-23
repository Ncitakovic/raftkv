package io.github.ncitakovic.raftkv.chaos;

import io.github.ncitakovic.raftkv.api.v1.GetRequest;
import io.github.ncitakovic.raftkv.api.v1.KeyValueGrpc;
import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.log.RaftLog;
import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * The RaftKV StatefulSet on a Kubernetes cluster (milestone 5, step 3), driven through {@code kubectl}:
 * the faults {@code KubernetesIT} injects, the pods' state, their Raft logs, and a client channel per pod.
 *
 * <p><b>Where.</b> The cluster must already run the manifests of {@code deploy/k8s} (for kind:
 * {@code deploy/kind/up.sh}). The kube context is {@code -Dk8s.context} (default {@code kind-raftkv}),
 * the {@code kubectl} binary {@code -Dk8s.kubectl} (default: from the {@code PATH}).
 *
 * <p><b>Reaching each pod.</b> One {@code kubectl port-forward pod/raftkv-N} per pod, on a fixed local
 * port, so the clients' channels stay valid. A port-forward is tied to one pod: when the pod is
 * deleted, a new one under the same name is a different pod. A supervisor thread therefore compares,
 * every {@value #SYNC_MS} ms, each forward with the pod of that name (by UID) and starts a new forward
 * once the new pod runs; a forward that exits on its own is started again too. It also resets the
 * reconnect backoff of a channel that failed, so a client does not wait for gRPC's backoff after the
 * forward is back.
 */
final class KubeCluster implements AutoCloseable {

    static final String NAMESPACE = "raftkv";
    static final String STATEFUL_SET = "raftkv";
    static final String SELECTOR = "app.kubernetes.io/component=node";
    static final int CLIENT_PORT = 50051;
    static final String DATA_DIR = "/var/lib/raftkv";
    static final long SYNC_MS = 300;

    /** A pod of the StatefulSet as {@code kubectl get pods} shows it. */
    record Pod(String name, String uid, String node, boolean deleting, String phase, boolean ready) {}

    private final String kubectl = System.getProperty("k8s.kubectl", "kubectl");
    private final String context = System.getProperty("k8s.context", "kind-raftkv");
    private final List<String> ids;
    private final Map<String, Forward> forwards = new LinkedHashMap<>();
    private final Thread supervisor;
    private volatile boolean closed;

    /** A port-forward to one pod and the client channel through it. */
    private final class Forward {
        final String id;
        final int localPort;
        final ManagedChannel channel;
        Process process;
        String uid;

        Forward(String id) {
            this.id = id;
            this.localPort = freePort();
            this.channel = ManagedChannelBuilder.forAddress("127.0.0.1", localPort).usePlaintext().build();
        }

        boolean running() {
            return process != null && process.isAlive();
        }

        void start(String podUid) {
            stop();
            ProcessBuilder pb = new ProcessBuilder(kubectl, "--context", context, "-n", NAMESPACE, "port-forward",
                    "--address", "127.0.0.1", "pod/" + id, localPort + ":" + CLIENT_PORT).redirectErrorStream(true);
            try {
                process = pb.start();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            uid = podUid;
            Process p = process;
            // Drain the output (a full pipe would block kubectl); once it listens, connect at once.
            Thread reader = new Thread(() -> {
                try (BufferedReader out = new BufferedReader(
                        new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = out.readLine()) != null) {
                        if (line.startsWith("Forwarding from")) {
                            channel.resetConnectBackoff();
                        }
                    }
                } catch (IOException e) {
                    // the process is gone; the supervisor starts a new one
                }
            }, "port-forward-" + id);
            reader.setDaemon(true);
            reader.start();
        }

        void stop() {
            if (process != null) {
                process.destroyForcibly();
                try {
                    process.waitFor(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                process = null;
            }
        }
    }

    KubeCluster(List<String> ids) {
        this.ids = List.copyOf(ids);
        for (String id : this.ids) {
            forwards.put(id, new Forward(id));
        }
        supervisor = new Thread(this::supervise, "port-forward-supervisor");
        supervisor.setDaemon(true);
    }

    void start() {
        supervisor.start();
    }

    List<String> ids() {
        return ids;
    }

    /** One channel per pod, in ID order, for {@link ChaosClient}. */
    Map<String, ManagedChannel> channels() {
        Map<String, ManagedChannel> channels = new LinkedHashMap<>();
        forwards.forEach((id, f) -> channels.put(id, f.channel));
        return channels;
    }

    private void supervise() {
        while (!closed) {
            try {
                sync();
            } catch (RuntimeException e) {
                // kubectl failed once (e.g. the API server is busy): try again next time
            }
            ChaosChecks.pause(SYNC_MS);
        }
    }

    private synchronized void sync() {
        Map<String, Pod> pods = pods();
        for (Forward f : forwards.values()) {
            Pod pod = pods.get(f.id);
            boolean usable = pod != null && !pod.deleting() && pod.phase().equals("Running");
            if (f.running() && (pod == null || pod.deleting() || !pod.uid().equals(f.uid))) {
                f.stop(); // its pod is gone or going: the forward would lead nowhere
            }
            if (!f.running() && usable && !closed) {
                f.start(pod.uid());
            }
            if (f.channel.getState(false) == ConnectivityState.TRANSIENT_FAILURE) {
                f.channel.resetConnectBackoff();
            }
        }
    }

    // ---- state ----

    /** The StatefulSet's pods by name, as the API server sees them now. */
    Map<String, Pod> pods() {
        String out = kubectl(Duration.ofSeconds(20), "get", "pods", "-l", SELECTOR, "-o",
                "jsonpath={range .items[*]}{.metadata.name}|{.metadata.uid}|{.spec.nodeName}|"
                        + "{.metadata.deletionTimestamp}|{.status.phase}|"
                        + "{.status.conditions[?(@.type=='Ready')].status};{end}");
        Map<String, Pod> pods = new LinkedHashMap<>();
        // One pod per ";"-separated item. No double quotes in the template: Java on Windows passes them
        // to kubectl unescaped.
        for (String line : out.split(";")) {
            if (line.isBlank()) {
                continue;
            }
            String[] f = line.trim().split("\\|", -1);
            pods.put(f[0], new Pod(f[0], f[1], f[2], !f[3].isEmpty(), f[4], f[5].equals("True")));
        }
        return pods;
    }

    /** Waits until every pod exists, is not being deleted and is ready; returns them. */
    Map<String, Pod> awaitAllReady(Duration max) {
        long deadline = System.nanoTime() + max.toNanos();
        Map<String, Pod> pods = Map.of();
        while (System.nanoTime() < deadline) {
            try {
                pods = pods();
                Map<String, Pod> now = pods;
                if (ids.stream().allMatch(id -> now.containsKey(id) && !now.get(id).deleting() && now.get(id).ready())) {
                    return pods;
                }
            } catch (RuntimeException e) {
                // the API server did not answer this time
            }
            ChaosChecks.pause(500);
        }
        throw new AssertionError("pods not all ready after " + max + ": " + pods.values());
    }

    /**
     * The pod that serves a linearizable read right now, if any: the leader, confirmed by a majority.
     * Followers refuse; a pod that is gone or has no forward yet does not answer.
     */
    Optional<String> leader() {
        for (Forward f : forwards.values()) {
            try {
                KeyValueGrpc.newBlockingStub(f.channel)
                        .withDeadlineAfter(1, TimeUnit.SECONDS)
                        .get(GetRequest.newBuilder().setKey("leader-probe").build());
                return Optional.of(f.id);
            } catch (StatusRuntimeException e) {
                // not the leader, or not reachable: try the next one
            }
        }
        return Optional.empty();
    }

    // ---- faults ----

    /** {@code kubectl delete pod}: SIGTERM, then the StatefulSet creates it again over the same volume. */
    void deletePod(String id) {
        kubectl(Duration.ofSeconds(90), "delete", "pod", id, "--wait=true");
    }

    /** Deletes every pod at once; waits until they are gone. */
    void deleteAllPods() {
        kubectl(Duration.ofSeconds(90), "delete", "pods", "-l", SELECTOR, "--wait=true");
    }

    /** {@code kubectl rollout restart}, then waits until every pod has been replaced, one at a time. */
    void rollingRestart() {
        kubectl(Duration.ofSeconds(30), "rollout", "restart", "statefulset/" + STATEFUL_SET);
        kubectl(Duration.ofMinutes(5), "rollout", "status", "statefulset/" + STATEFUL_SET, "--timeout=300s");
    }

    /**
     * {@code kubectl drain}: cordons the node and evicts its pods through the eviction API, which
     * respects the PodDisruptionBudget.
     */
    void drain(String node) {
        kubectl(Duration.ofMinutes(3), "drain", node, "--ignore-daemonsets", "--delete-emptydir-data",
                "--timeout=150s");
    }

    void uncordon(String node) {
        kubectl(Duration.ofSeconds(30), "uncordon", node);
    }

    // ---- logs ----

    /**
     * Every pod's Raft log, read from a copy of its {@code raft-log} file ({@code kubectl exec cat},
     * byte for byte). Call it only while nothing is being written.
     */
    Map<String, List<LogEntry>> logs(Path workDir) {
        Map<String, List<LogEntry>> logs = new LinkedHashMap<>();
        for (String id : ids) {
            Path copy = workDir.resolve("raft-log-" + id + "-" + System.nanoTime());
            run(Duration.ofSeconds(30), copy, kubectl, "--context", context, "-n", NAMESPACE, "exec", id, "--",
                    "cat", DATA_DIR + "/raft-log");
            try (RaftLog log = RaftLog.open(copy)) {
                List<LogEntry> entries = new ArrayList<>();
                for (long i = 1; i <= log.lastIndex(); i++) {
                    entries.add(log.entry(i));
                }
                logs.put(id, entries);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return logs;
    }

    /** The last lines of every pod's output, for a failure message. */
    String tailOfLogs(int lines) {
        StringBuilder sb = new StringBuilder();
        for (String id : ids) {
            sb.append("---- ").append(id).append(" ----\n");
            try {
                sb.append(kubectl(Duration.ofSeconds(20), "logs", id, "--tail=" + lines));
            } catch (RuntimeException e) {
                sb.append("(no logs: ").append(e.getMessage()).append(")\n");
            }
        }
        return sb.toString();
    }

    @Override
    public void close() {
        closed = true;
        synchronized (this) {
            for (Forward f : forwards.values()) {
                f.stop();
                f.channel.shutdownNow();
            }
        }
    }

    // ---- kubectl ----

    /** Runs {@code kubectl} in the namespace; returns its output, or throws if it fails. */
    String kubectl(Duration timeout, String... args) {
        List<String> command = new ArrayList<>(List.of(kubectl, "--context", context, "-n", NAMESPACE));
        command.addAll(List.of(args));
        return run(timeout, null, command.toArray(String[]::new));
    }

    /**
     * Runs a command; its standard output goes to {@code output} if given, else it is returned.
     * Standard error goes into the exception's message if the command fails.
     */
    private static String run(Duration timeout, Path output, String... command) {
        try {
            Path err = Files.createTempFile("kubectl", ".err");
            Path out = output != null ? output : Files.createTempFile("kubectl", ".out");
            try {
                Process p = new ProcessBuilder(command).redirectOutput(out.toFile()).redirectError(err.toFile()).start();
                if (!p.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                    p.destroyForcibly();
                    throw new IllegalStateException(String.join(" ", command) + ": no result after " + timeout);
                }
                if (p.exitValue() != 0) {
                    throw new IllegalStateException(String.join(" ", command) + " failed (" + p.exitValue() + "): "
                            + Files.readString(err).trim());
                }
                return output != null ? "" : Files.readString(out);
            } finally {
                Files.deleteIfExists(err);
                if (output == null) {
                    Files.deleteIfExists(out);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
