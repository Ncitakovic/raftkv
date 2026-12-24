package io.github.ncitakovic.raftkv.chaos;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.model.ContainerNetwork;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import io.github.ncitakovic.raftkv.api.v1.GetRequest;
import io.github.ncitakovic.raftkv.api.v1.KeyValueGrpc;
import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.log.RaftLog;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthGrpc;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.images.builder.ImageFromDockerfile;

/**
 * A 3-node RaftKV cluster in Docker containers, with the faults the chaos tests inject.
 *
 * <p><b>Image.</b> Built from {@code target/raftkv.jar} (the chaos profile runs after
 * {@code package}) on a plain JRE image, so a test run does not rebuild the project inside Docker.
 * The production {@code Dockerfile} is built separately in CI.
 *
 * <p><b>Two networks per container.</b> Clients reach each node through a published port on the
 * default bridge network. Nodes reach each other on a network of their own, under the aliases their
 * {@code RAFTKV_PEERS} name ({@code raftkv-a}, ...). {@link #disconnect} takes a node off the Raft
 * network only: it is cut off from its peers, while clients can still reach it, which is exactly
 * how a deposed leader could serve stale reads.
 *
 * <p><b>Fixed host ports</b>, picked free at start: a container that is killed and started again
 * keeps its port, so the clients' channels stay valid.
 */
final class DockerCluster implements AutoCloseable {

    static final int CLIENT_PORT = 50051;
    static final int RAFT_PORT = 50052;
    static final String DATA_DIR = "/data";

    private final List<String> ids;
    /**
     * The nodes' network for Raft traffic. <b>Internal</b>, so it never becomes a container's default
     * gateway: otherwise Docker (28 and 29) may pick it over the default bridge, depending on how the
     * networks' names sort (Testcontainers names it with a random UUID), and route the published
     * client port through it; cutting a node off from its peers would then cut its clients off too,
     * and a stale leader could not show itself to them. {@code DockerChaosIT} checks that a node cut
     * off from its peers still answers clients.
     */
    private final Network raftNetwork = Network.builder()
            .createNetworkCmdModifier(cmd -> cmd.withInternal(true))
            .build();
    private final Map<String, Node> nodes = new LinkedHashMap<>();
    private final DockerClient docker = DockerClientFactory.instance().client();

    private record Node(String id, GenericContainer<?> container, int hostPort, ManagedChannel channel) {}

    /** A container that joins the Raft network, under its alias, before it starts. */
    private final class RaftContainer extends GenericContainer<RaftContainer> {
        private final String alias;

        RaftContainer(ImageFromDockerfile image, String alias) {
            super(image);
            this.alias = alias;
        }

        @Override
        protected void containerIsCreated(String containerId) {
            connect(containerId, alias);
        }
    }

    DockerCluster(List<String> ids, Path jar) {
        this(ids, jar, Map.of());
    }

    /** @param env extra environment for every node, such as {@code RAFTKV_GROUP_COMMIT} */
    DockerCluster(List<String> ids, Path jar, Map<String, String> env) {
        this.ids = List.copyOf(ids);
        if (!Files.isRegularFile(jar)) {
            throw new IllegalStateException(jar + " is missing: run the chaos tests with ./mvnw verify -Pchaos");
        }
        ImageFromDockerfile image = new ImageFromDockerfile("raftkv-chaos", false)
                .withFileFromPath("raftkv.jar", jar)
                .withDockerfileFromBuilder(b -> b.from("eclipse-temurin:21-jre")
                        .copy("raftkv.jar", "/app/raftkv.jar")
                        .entryPoint("java", "-XX:MaxRAMPercentage=75", "-jar", "/app/raftkv.jar")
                        .build());
        for (String id : this.ids) {
            int hostPort = freePort();
            String peers = this.ids.stream().filter(p -> !p.equals(id))
                    .map(p -> p + "=" + alias(p) + ":" + RAFT_PORT)
                    .collect(Collectors.joining(","));
            RaftContainer container = new RaftContainer(image, alias(id))
                    .withEnv("RAFTKV_NODE_ID", id)
                    .withEnv("RAFTKV_PEERS", peers)
                    .withEnv("RAFTKV_PORT", Integer.toString(CLIENT_PORT))
                    .withEnv("RAFTKV_RAFT_PORT", Integer.toString(RAFT_PORT))
                    .withEnv("RAFTKV_DATA_DIR", DATA_DIR)
                    .withEnv(env)
                    .withCreateContainerCmdModifier(cmd -> {
                        cmd.withName("raftkv-chaos-" + id + "-" + hostPort);
                        cmd.withExposedPorts(ExposedPort.tcp(CLIENT_PORT));
                        cmd.getHostConfig().withPortBindings(
                                new PortBinding(Ports.Binding.bindPort(hostPort), ExposedPort.tcp(CLIENT_PORT)));
                    });
            ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", hostPort).usePlaintext().build();
            nodes.put(id, new Node(id, container, hostPort, channel));
        }
    }

    static String alias(String id) {
        return "raftkv-" + id;
    }

    void start() {
        nodes.values().forEach(n -> n.container().start());
    }

    List<String> ids() {
        return ids;
    }

    /** One channel per node, in ID order, for {@link ChaosClient}. */
    Map<String, ManagedChannel> channels() {
        Map<String, ManagedChannel> channels = new LinkedHashMap<>();
        nodes.forEach((id, n) -> channels.put(id, n.channel()));
        return channels;
    }

    /**
     * Whether a client can reach the node: it answers the gRPC health check, which involves no Raft.
     * A node cut off from its peers must still pass; a killed or paused one cannot.
     */
    boolean reachableByClients(String id) {
        try {
            HealthGrpc.newBlockingStub(channels().get(id)).withDeadlineAfter(1, TimeUnit.SECONDS)
                    .check(HealthCheckRequest.getDefaultInstance());
            return true;
        } catch (StatusRuntimeException e) {
            return false;
        }
    }

    /**
     * The node that serves a linearizable read right now, if any: the leader, confirmed by a
     * majority. Followers refuse, and a node that is down, paused or cut off does not answer in time.
     */
    Optional<String> leader() {
        for (Node n : nodes.values()) {
            try {
                KeyValueGrpc.newBlockingStub(n.channel())
                        .withDeadlineAfter(1, TimeUnit.SECONDS)
                        .get(GetRequest.newBuilder().setKey("leader-probe").build());
                return Optional.of(n.id());
            } catch (StatusRuntimeException e) {
                // not the leader, or not reachable: try the next one
            }
        }
        return Optional.empty();
    }

    // ---- faults ----

    /** {@code docker kill}: SIGKILL, no shutdown hook; the container and its data stay. */
    void kill(String id) {
        docker.killContainerCmd(containerId(id)).exec();
    }

    /** Starts a killed container again, over the same data directory and host port. */
    void restart(String id) {
        docker.startContainerCmd(containerId(id)).exec();
    }

    /** {@code docker pause}: the process is frozen, like a long GC pause or a stalled VM. */
    void pause(String id) {
        docker.pauseContainerCmd(containerId(id)).exec();
    }

    void unpause(String id) {
        docker.unpauseContainerCmd(containerId(id)).exec();
    }

    /** Takes {@code id} off the Raft network: cut off from its peers, still reachable by clients. */
    void disconnect(String id) {
        docker.disconnectFromNetworkCmd().withNetworkId(raftNetwork.getId()).withContainerId(containerId(id)).exec();
    }

    /** Puts {@code id} back on the Raft network under its alias. */
    void reconnect(String id) {
        connect(containerId(id), alias(id));
    }

    private void connect(String containerId, String alias) {
        docker.connectToNetworkCmd()
                .withNetworkId(raftNetwork.getId())
                .withContainerId(containerId)
                .withContainerNetwork(new ContainerNetwork().withAliases(alias))
                .exec();
    }

    private String containerId(String id) {
        return nodes.get(id).container().getContainerId();
    }

    // ---- logs ----

    /**
     * Every node's Raft log, read from a copy of its {@code raft-log} file. Call it only while
     * nothing is being written (no client traffic), so no copy catches an append half-way.
     */
    Map<String, List<LogEntry>> logs(Path workDir) {
        Map<String, List<LogEntry>> logs = new LinkedHashMap<>();
        for (Node n : nodes.values()) {
            Path copy = workDir.resolve("raft-log-" + n.id() + "-" + System.nanoTime());
            n.container().copyFileFromContainer(DATA_DIR + "/raft-log", copy.toString());
            try (RaftLog log = RaftLog.open(copy)) {
                List<LogEntry> entries = new ArrayList<>();
                for (long i = 1; i <= log.lastIndex(); i++) {
                    entries.add(log.entry(i));
                }
                logs.put(n.id(), entries);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return logs;
    }

    /** How many lines of all nodes' output so far contain {@code text}. */
    long countInLogs(String text) {
        long count = 0;
        for (Node n : nodes.values()) {
            count += n.container().getLogs().lines().filter(line -> line.contains(text)).count();
        }
        return count;
    }

    /** The last lines of every node's output, for a failure message. */
    String tailOfLogs(int lines) {
        StringBuilder sb = new StringBuilder();
        for (Node n : nodes.values()) {
            String[] all = n.container().getLogs().split("\n");
            sb.append("---- ").append(n.id()).append(" ----\n");
            for (int i = Math.max(0, all.length - lines); i < all.length; i++) {
                sb.append(all[i]).append('\n');
            }
        }
        return sb.toString();
    }

    @Override
    public void close() {
        for (Node n : nodes.values()) {
            n.channel().shutdownNow();
            try {
                n.container().stop();
            } catch (RuntimeException e) {
                // already gone; keep closing the others
            }
        }
        raftNetwork.close();
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
