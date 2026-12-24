package io.github.ncitakovic.raftkv.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.KeyValueGrpc;
import io.github.ncitakovic.raftkv.api.v1.PutRequest;
import io.github.ncitakovic.raftkv.api.v1.PutResponse;
import io.github.ncitakovic.raftkv.server.KeyValueService;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class LeaderClientTest {

    private final List<Server> servers = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private final List<String> calls = new CopyOnWriteArrayList<>();

    @AfterEach
    void stop() {
        channels.forEach(ManagedChannel::shutdownNow);
        servers.forEach(Server::shutdownNow);
    }

    @Test
    void followsTheLeaderAFollowerNamesAndStaysThere() throws Exception {
        LeaderClient client = new LeaderClient(nodes(Map.of("a", "c", "b", "c", "c", "")), Duration.ofSeconds(1));

        client.put("k", ByteString.copyFromUtf8("v"));
        client.put("k", ByteString.copyFromUtf8("w"));

        assertEquals(List.of("a", "c", "c"), calls);
        assertEquals("c", client.target());
    }

    @Test
    void movesToTheNextNodeWhenNoLeaderIsNamedOrANodeIsDown() throws Exception {
        LeaderClient client = new LeaderClient(nodes(Map.of("a", "?", "b", "-", "c", "")), Duration.ofSeconds(1));

        client.put("k", ByteString.copyFromUtf8("v"));

        assertEquals(List.of("a", "b", "c"), calls);
    }

    @Test
    void givesUpAfterThreeRoundsWithTheLastError() throws Exception {
        LeaderClient client = new LeaderClient(nodes(Map.of("a", "-", "b", "?")), Duration.ofSeconds(1));

        StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                () -> client.put("k", ByteString.copyFromUtf8("v")));

        assertEquals(6, calls.size());
        assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
    }

    /**
     * One in-process node per entry, in key order. Behaviour: "" = leader (accepts), "-" = down
     * (UNAVAILABLE), "?" = follower without a leader, any other value = follower naming that leader.
     */
    private Map<String, ManagedChannel> nodes(Map<String, String> behaviour) throws Exception {
        Map<String, ManagedChannel> result = new LinkedHashMap<>();
        for (String id : behaviour.keySet().stream().sorted().toList()) {
            String b = behaviour.get(id);
            String name = InProcessServerBuilder.generateName();
            servers.add(InProcessServerBuilder.forName(name).directExecutor().addService(new KeyValueGrpc.KeyValueImplBase() {
                @Override
                public void put(PutRequest request, StreamObserver<PutResponse> response) {
                    calls.add(id);
                    if (b.isEmpty()) {
                        response.onNext(PutResponse.getDefaultInstance());
                        response.onCompleted();
                    } else if (b.equals("-")) {
                        response.onError(Status.UNAVAILABLE.asRuntimeException());
                    } else {
                        Metadata trailers = new Metadata();
                        if (!b.equals("?")) {
                            trailers.put(KeyValueService.LEADER_ID, b);
                        }
                        response.onError(Status.FAILED_PRECONDITION.asRuntimeException(trailers));
                    }
                }
            }).build().start());
            ManagedChannel channel = InProcessChannelBuilder.forName(name).directExecutor().build();
            channels.add(channel);
            result.put(id, channel);
        }
        return result;
    }
}
