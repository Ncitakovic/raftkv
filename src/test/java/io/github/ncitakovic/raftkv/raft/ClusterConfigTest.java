package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ClusterConfigTest {

    private static ClusterConfig fromEnv(Map<String, String> env) {
        return ClusterConfig.fromEnv(env::get);
    }

    @Test
    void withoutPeersTheNodeIsAOneMemberCluster() {
        ClusterConfig alone = fromEnv(Map.of());
        assertTrue(alone.singleNode());
        assertEquals(ClusterConfig.DEFAULT_SINGLE_NODE_ID, alone.nodeId());

        ClusterConfig named = fromEnv(Map.of("RAFTKV_NODE_ID", "a", "RAFTKV_PEERS", "  "));
        assertTrue(named.singleNode());
        assertEquals("a", named.nodeId());
    }

    @Test
    void parsesNodeIdPeersInOrderAndRaftPort() {
        ClusterConfig config = fromEnv(Map.of(
                "RAFTKV_NODE_ID", "a",
                "RAFTKV_PEERS", "c=raftkv-c:50052, b=raftkv-b:50052",
                "RAFTKV_RAFT_PORT", "6000"));

        assertEquals("a", config.nodeId());
        assertEquals(6000, config.raftPort());
        assertEquals(Map.of("b", "raftkv-b:50052", "c", "raftkv-c:50052"), config.peers());
        assertEquals(List.of("c", "b"), List.copyOf(config.peers().keySet()));
    }

    @Test
    void raftPortDefaultsTo50052() {
        ClusterConfig config = fromEnv(Map.of("RAFTKV_NODE_ID", "a", "RAFTKV_PEERS", "b=localhost:7000"));
        assertEquals(50052, config.raftPort());
    }

    @Test
    void ownEntryInThePeerListIsLeftOut() {
        String all = "raftkv-0=raftkv-0.raftkv-peers:50052,raftkv-1=raftkv-1.raftkv-peers:50052,"
                + "raftkv-2=raftkv-2.raftkv-peers:50052";
        ClusterConfig config = fromEnv(Map.of("RAFTKV_NODE_ID", "raftkv-1", "RAFTKV_PEERS", all));
        assertEquals("raftkv-1", config.nodeId());
        assertEquals(List.of("raftkv-0", "raftkv-2"), List.copyOf(config.peers().keySet()));
        assertEquals("raftkv-2.raftkv-peers:50052", config.peers().get("raftkv-2"));
        assertFalse(config.singleNode());
    }

    @Test
    void peerListWithOnlyThisNodeIsAOneMemberCluster() {
        ClusterConfig config = fromEnv(Map.of("RAFTKV_NODE_ID", "a", "RAFTKV_PEERS", "a=raftkv-a:50052"));
        assertTrue(config.singleNode());
    }

    @Test
    void theConstructorStillRefusesThisNodeAmongItsPeers() {
        assertThrows(IllegalArgumentException.class, () -> new ClusterConfig("a", 50052, Map.of("a", "h:1")));
    }

    @Test
    void peersRequireANodeId() {
        assertThrows(IllegalArgumentException.class, () -> fromEnv(Map.of("RAFTKV_PEERS", "b=raftkv-b:50052")));
    }

    @Test
    void rejectsInvalidSettings() {
        for (String peers : List.of("b", "b=", "=host:1", "b=host", "b=host:", "b=host:x", "b=host:70000",
                "b=h:1,b=h:2", "b=h:1,a=h:2,a=h:3", "b=h:1,a=h:x")) {
            assertThrows(IllegalArgumentException.class,
                    () -> fromEnv(Map.of("RAFTKV_NODE_ID", "a", "RAFTKV_PEERS", peers)), peers);
        }
        assertThrows(IllegalArgumentException.class, () -> fromEnv(Map.of(
                "RAFTKV_NODE_ID", "a", "RAFTKV_PEERS", "b=h:1", "RAFTKV_RAFT_PORT", "fast")));
    }
}
