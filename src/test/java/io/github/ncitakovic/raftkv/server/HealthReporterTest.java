package io.github.ncitakovic.raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.raft.RaftStatus;
import io.github.ncitakovic.raftkv.raft.Role;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import java.io.IOException;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The liveness and readiness health services, checked as Kubernetes checks them: over gRPC. */
class HealthReporterTest {

    private final HealthStatusManager health = new HealthStatusManager();
    private HealthReporter reporter;
    private Server server;
    private ManagedChannel channel;

    @BeforeEach
    void setUp() throws IOException {
        reporter = new HealthReporter(health);
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor().addService(health.getHealthService())
                .build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterEach
    void tearDown() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    private ServingStatus check(String service) {
        return HealthGrpc.newBlockingStub(channel)
                .check(HealthCheckRequest.newBuilder().setService(service).build())
                .getStatus();
    }

    private static RaftStatus status(Role role, long term, String leader) {
        return new RaftStatus(role, term, Optional.ofNullable(leader));
    }

    @Test
    void neitherAliveNorReadyBeforeTheServerStarts() {
        assertEquals(ServingStatus.NOT_SERVING, check(HealthReporter.LIVENESS));
        assertEquals(ServingStatus.NOT_SERVING, check(HealthReporter.READINESS));
    }

    @Test
    void aliveButNotReadyUntilTheNodeKnowsALeader() {
        reporter.serverStarted();
        reporter.statusChanged(status(Role.FOLLOWER, 0, null));

        assertEquals(ServingStatus.SERVING, check(HealthReporter.LIVENESS));
        assertEquals(ServingStatus.NOT_SERVING, check(HealthReporter.READINESS));
    }

    @Test
    void readinessFollowsTheNodeThroughElectionsAndTerms() {
        reporter.serverStarted();

        reporter.statusChanged(status(Role.FOLLOWER, 2, "b")); // learned the leader of term 2
        assertEquals(ServingStatus.SERVING, check(HealthReporter.READINESS));

        reporter.statusChanged(status(Role.PRE_CANDIDATE, 2, null)); // lost it: campaigning
        assertEquals(ServingStatus.NOT_SERVING, check(HealthReporter.READINESS));

        reporter.statusChanged(status(Role.CANDIDATE, 3, null));
        assertEquals(ServingStatus.NOT_SERVING, check(HealthReporter.READINESS));

        reporter.statusChanged(status(Role.LEADER, 3, "a")); // won
        assertEquals(ServingStatus.SERVING, check(HealthReporter.READINESS));

        reporter.statusChanged(status(Role.FOLLOWER, 4, null)); // a newer term, its leader not heard yet
        assertEquals(ServingStatus.NOT_SERVING, check(HealthReporter.READINESS));

        assertEquals(ServingStatus.SERVING, check(HealthReporter.LIVENESS), "liveness does not follow Raft");
    }

    @Test
    void aStoppedNodeIsNeitherReadyNorAlive() {
        reporter.serverStarted();
        reporter.statusChanged(status(Role.LEADER, 1, "a"));

        reporter.stopped();

        assertEquals(ServingStatus.NOT_SERVING, check(HealthReporter.LIVENESS));
        assertEquals(ServingStatus.NOT_SERVING, check(HealthReporter.READINESS));
    }

    @Test
    void aNodeThatStoppedBeforeTheServersListenIsNeverAlive() {
        reporter.stopped(); // on the Raft thread, e.g. an unreadable snapshot found while starting

        reporter.serverStarted(); // on the main thread, a moment later

        assertEquals(ServingStatus.NOT_SERVING, check(HealthReporter.LIVENESS));
        assertEquals(ServingStatus.NOT_SERVING, check(HealthReporter.READINESS));
    }

    @Test
    void readyMeansKnowingTheLeaderOfTheCurrentTerm() {
        assertTrue(HealthReporter.ready(status(Role.LEADER, 1, "a")));
        assertTrue(HealthReporter.ready(status(Role.FOLLOWER, 1, "a")));
        assertFalse(HealthReporter.ready(status(Role.FOLLOWER, 1, null)));
        assertFalse(HealthReporter.ready(status(Role.PRE_CANDIDATE, 1, null)));
        assertFalse(HealthReporter.ready(status(Role.CANDIDATE, 1, null)));
    }
}
