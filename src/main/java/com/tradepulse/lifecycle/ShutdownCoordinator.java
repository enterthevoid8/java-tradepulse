package com.tradepulse.lifecycle;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Phaser;

/**
 * Ordered, multi-phase graceful shutdown:
 *   phase 0: stop intake (gateways, feeds)
 *   phase 1: drain in-flight work (matching, risk)
 *   phase 2: flush state & close pools (settlement, analytics, notifications)
 *
 * CONCEPTS: Phaser - like a CyclicBarrier whose party count can change at
 * runtime (services register/deregister dynamically) and which advances
 * through numbered phases. arriveAndAwaitAdvance() = "I finished this phase,
 * wait for everyone". Also: JVM shutdown hooks as the trigger.
 */
public final class ShutdownCoordinator {

    public interface PhasedService {
        String name();
        void onPhase(int phase) throws Exception;
    }

    private final Phaser phaser = new Phaser(1);   // party 1 = the coordinator itself
    private final List<PhasedService> services = new ArrayList<>();

    public void register(PhasedService service) {
        services.add(service);
    }

    public void installHook() {
        Runtime.getRuntime().addShutdownHook(new Thread(this::run, "shutdown-coordinator"));
    }

    public void run() {
        System.out.println("\n[shutdown] beginning coordinated shutdown");
        List<Thread> threads = new ArrayList<>();
        for (PhasedService svc : services) {
            phaser.register();                                    // dynamic party registration
            Thread t = new Thread(() -> {
                try {
                    for (int phase = 0; phase <= 2; phase++) {
                        svc.onPhase(phase);
                        System.out.printf("[shutdown] %-22s completed phase %d%n", svc.name(), phase);
                        phaser.arriveAndAwaitAdvance();           // lockstep with all services
                    }
                } catch (Exception e) {
                    System.err.println("[shutdown] " + svc.name() + " failed: " + e);
                    phaser.forceTermination();                    // never hang shutdown forever
                } finally {
                    phaser.arriveAndDeregister();
                }
            }, "shutdown-" + svc.name());
            threads.add(t);
            t.start();
        }
        // Coordinator marches through the same phases, then bows out.
        for (int phase = 0; phase <= 2; phase++) {
            phaser.arriveAndAwaitAdvance();
        }
        phaser.arriveAndDeregister();
        for (Thread t : threads) {
            try {
                t.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        System.out.println("[shutdown] complete");
    }
}
