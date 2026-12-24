package io.github.ncitakovic.raftkv.bench;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.GetRequest;
import io.github.ncitakovic.raftkv.api.v1.KeyValueGrpc;
import io.github.ncitakovic.raftkv.api.v1.PutRequest;
import io.github.ncitakovic.raftkv.server.KeyValueService;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * A benchmark client over the real gRPC API: it sends to the node it believes leads, follows the
 * leader named by a follower's {@code FAILED_PRECONDITION}, and moves to the next node after any
 * other error. One call is one benchmark operation, redirects included. Not thread-safe: one per
 * client thread.
 */
public final class LeaderClient {

    private final List<String> ids;
    private final Map<String, ManagedChannel> channels;
    private final Duration deadline;
    private final int maxAttempts;
    private int target;

    public LeaderClient(Map<String, ManagedChannel> channels, Duration deadline) {
        this.ids = new ArrayList<>(channels.keySet());
        this.channels = Map.copyOf(channels);
        this.deadline = deadline;
        this.maxAttempts = 3 * ids.size();
    }

    public void put(String key, ByteString value) {
        PutRequest request = PutRequest.newBuilder().setKey(key).setValue(value).build();
        call(stub -> stub.put(request));
    }

    public void get(String key) {
        GetRequest request = GetRequest.newBuilder().setKey(key).build();
        call(stub -> stub.get(request));
    }

    /** The node this client sends to next. */
    public String target() {
        return ids.get(target);
    }

    private void call(Function<KeyValueGrpc.KeyValueBlockingStub, ?> rpc) {
        StatusRuntimeException last = null;
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            KeyValueGrpc.KeyValueBlockingStub stub = KeyValueGrpc.newBlockingStub(channels.get(ids.get(target)))
                    .withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS);
            try {
                rpc.apply(stub);
                return;
            } catch (StatusRuntimeException e) {
                last = e;
                target = next(e);
            }
        }
        throw last;
    }

    /** The leader a follower named, if it is one of ours; otherwise the next node in order. */
    int next(StatusRuntimeException e) {
        if (e.getStatus().getCode() == Status.Code.FAILED_PRECONDITION) {
            Metadata trailers = e.getTrailers();
            String leader = trailers == null ? null : trailers.get(KeyValueService.LEADER_ID);
            int index = leader == null ? -1 : ids.indexOf(leader);
            if (index >= 0 && index != target) {
                return index;
            }
        }
        return (target + 1) % ids.size();
    }
}
