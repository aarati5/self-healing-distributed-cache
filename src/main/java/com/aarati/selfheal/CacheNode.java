package com.aarati.selfheal;

/**
 * Entry point. Run one instance of this per cache node.
 *
 * Example (3-node cluster, replication factor 2), run each in its own terminal:
 *
 *   java -cp out com.aarati.selfheal.CacheNode --id=n1 --port=8081 --peers=n1@localhost:8081,n2@localhost:8082,n3@localhost:8083 --rf=2
 *   java -cp out com.aarati.selfheal.CacheNode --id=n2 --port=8082 --peers=n1@localhost:8081,n2@localhost:8082,n3@localhost:8083 --rf=2
 *   java -cp out com.aarati.selfheal.CacheNode --id=n3 --port=8083 --peers=n1@localhost:8081,n2@localhost:8082,n3@localhost:8083 --rf=2
 */
public class CacheNode {

    public static void main(String[] args) throws Exception {
        var opts = parseArgs(args);

        String id = require(opts, "id");
        int port = Integer.parseInt(require(opts, "port"));
        String peersArg = require(opts, "peers"); // n1@host:port,n2@host:port,...
        int rf = Integer.parseInt(opts.getOrDefault("rf", "2"));
        int heartbeatMs = Integer.parseInt(opts.getOrDefault("heartbeatMs", "1000"));
        int deadThreshold = Integer.parseInt(opts.getOrDefault("deadThreshold", "3"));
        int rebalanceMs = Integer.parseInt(opts.getOrDefault("rebalanceMs", "3000"));
        int retryCount = Integer.parseInt(opts.getOrDefault("retryCount", "1"));
        String host = opts.getOrDefault("host", "localhost");

        Membership membership = new Membership(id, host, port, heartbeatMs, deadThreshold);

        for (String peerSpec : peersArg.split(",")) {
            // format: id@host:port
            String[] idAndAddr = peerSpec.split("@");
            String peerId = idAndAddr[0];
            if (peerId.equals(id)) continue; // skip self, already added by Membership constructor
            String[] hostPort = idAndAddr[1].split(":");
            membership.addPeer(peerId, hostPort[0], Integer.parseInt(hostPort[1]));
        }

        CacheStore store = new CacheStore();
        Rebalancer rebalancer = new Rebalancer(membership, store, rf, rebalanceMs);
        ApiServer api = new ApiServer(port, store, membership, rf, retryCount);

        membership.start();
        rebalancer.start();
        api.start();

        System.out.println("=================================================");
        System.out.println(" Self-Healing Distributed Cache node started");
        System.out.println(" id=" + id + "  listening on http://" + host + ":" + port);
        System.out.println(" known peers=" + peersArg);
        System.out.println(" replication factor=" + rf + "  heartbeatMs=" + heartbeatMs
                + "  deadThreshold=" + deadThreshold + "  rebalanceMs=" + rebalanceMs);
        System.out.println(" Try:");
        System.out.println("   curl -X PUT \"http://" + host + ":" + port + "/cache/hello?ttlMs=60000\" -d world");
        System.out.println("   curl \"http://" + host + ":" + port + "/cache/hello\"");
        System.out.println("   curl \"http://" + host + ":" + port + "/status\"");
        System.out.println("=================================================");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            membership.stop();
            rebalancer.stop();
            store.stop();
            api.stop();
        }));
    }

    private static java.util.Map<String, String> parseArgs(String[] args) {
        java.util.Map<String, String> map = new java.util.HashMap<>();
        for (String arg : args) {
            if (arg.startsWith("--")) {
                String kv = arg.substring(2);
                int eq = kv.indexOf('=');
                if (eq > 0) {
                    map.put(kv.substring(0, eq), kv.substring(eq + 1));
                }
            }
        }
        return map;
    }

    private static String require(java.util.Map<String, String> map, String key) {
        String v = map.get(key);
        if (v == null) {
            throw new IllegalArgumentException("missing required --" + key + "=... argument");
        }
        return v;
    }
}
