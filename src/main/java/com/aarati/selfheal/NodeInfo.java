package com.aarati.selfheal;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tracks everything we know about one physical node in the cluster:
 * where it lives, whether we currently believe it is alive, and an
 * "incarnation" counter used to resolve conflicting gossip (higher wins).
 */
public class NodeInfo {

    public enum State { ALIVE, DEAD }

    public final String id;
    public final String host;
    public final int port;

    private final AtomicReference<State> state = new AtomicReference<>(State.ALIVE);
    private final AtomicLong incarnation = new AtomicLong(0);
    private final AtomicInteger missedHeartbeats = new AtomicInteger(0);
    private volatile long lastSeenMillis = System.currentTimeMillis();

    public NodeInfo(String id, String host, int port) {
        this.id = id;
        this.host = host;
        this.port = port;
    }

    public String baseUrl() {
        return "http://" + host + ":" + port;
    }

    public State getState() {
        return state.get();
    }

    public long getIncarnation() {
        return incarnation.get();
    }

    public boolean isAlive() {
        return state.get() == State.ALIVE;
    }

    /** Called after a successful heartbeat reply from this node. */
    public void markAlive() {
        missedHeartbeats.set(0);
        lastSeenMillis = System.currentTimeMillis();
        if (state.get() != State.ALIVE) {
            state.set(State.ALIVE);
            incarnation.incrementAndGet();
        }
    }

    /** Called after a failed/timed-out heartbeat attempt to this node. */
    public int recordMissedHeartbeat(int deadThreshold) {
        int missed = missedHeartbeats.incrementAndGet();
        if (missed >= deadThreshold && state.get() != State.DEAD) {
            state.set(State.DEAD);
            incarnation.incrementAndGet();
        }
        return missed;
    }

    /**
     * Merge in what a peer told us about this same node id, in case the
     * peer's information is newer (higher incarnation) than ours. This is
     * how failure/recovery knowledge propagates cluster-wide (gossip).
     */
    public void mergeFrom(State otherState, long otherIncarnation) {
        if (otherIncarnation > incarnation.get()) {
            incarnation.set(otherIncarnation);
            state.set(otherState);
        }
    }

    public long getLastSeenMillis() {
        return lastSeenMillis;
    }

    @Override
    public String toString() {
        return id + "@" + host + ":" + port + " [" + state.get() + ", inc=" + incarnation.get() + "]";
    }
}
