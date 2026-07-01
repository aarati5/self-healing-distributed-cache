package com.aarati.selfheal;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Continuously fires PUT/GET traffic at ONE coordinator node so you can
 * `kill -9` another node mid-run and watch the cluster keep serving
 * requests with zero failures (beyond the configured retry) - this is
 * the live demo for requirement 07.
 *
 * Usage:
 *   java -cp out com.aarati.selfheal.DemoClient http://localhost:8081
 *
 * While it's running, in another terminal, find and kill one of the OTHER
 * node processes (e.g. `jps` then `kill -9 <pid>`), then watch the
 * success/fail counters printed once per second. Failures should stay at
 * (or very near) zero because reads/writes automatically fall back to the
 * next replica owner.
 */
public class DemoClient {

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("usage: java com.aarati.selfheal.DemoClient http://localhost:8081");
            return;
        }
        String coordinator = args[0];
        int intervalMs = args.length > 1 ? Integer.parseInt(args[1]) : 50;

        AtomicLong success = new AtomicLong();
        AtomicLong failure = new AtomicLong();
        AtomicLong requestNum = new AtomicLong();

        Thread reporter = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(1000);
                    System.out.printf("[demo] total=%d  success=%d  failed=%d%n",
                            requestNum.get(), success.get(), failure.get());
                } catch (InterruptedException ignored) {
                    return;
                }
            }
        });
        reporter.setDaemon(true);
        reporter.start();

        System.out.println("Sending PUT+GET traffic to " + coordinator + " every " + intervalMs + "ms. Ctrl+C to stop.");
        System.out.println("Kill one of the OTHER node processes now and watch the failed count stay near zero.");

        while (true) {
            long n = requestNum.incrementAndGet();
            String key = "demo-key-" + (n % 20); // reuse a small key set so replicas matter
            String value = "value-" + n;

            boolean putOk = HttpUtil.put(coordinator + "/cache/" + key + "?ttlMs=30000", value, 1500)
                    .map(r -> r.ok()).orElse(false);
            boolean getOk = HttpUtil.get(coordinator + "/cache/" + key, 1500)
                    .map(r -> r.ok()).orElse(false);

            if (putOk && getOk) success.incrementAndGet();
            else failure.incrementAndGet();

            Thread.sleep(intervalMs);
        }
    }
}
