package com.tradepulse.lifecycle;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Services initialize in parallel; trading must not open until ALL are ready.
 *
 * CONCEPTS: CountDownLatch - a one-shot gate. Each service counts down once
 * when ready; the main thread awaits the gate. Compare with CyclicBarrier
 * (reusable, parties wait for EACH OTHER) and Phaser (dynamic parties) -
 * this project uses all three where each actually fits.
 */
public final class StartupCoordinator {

    private final CountDownLatch ready;

    public StartupCoordinator(int serviceCount) {
        this.ready = new CountDownLatch(serviceCount);
    }

    public void serviceReady(String name) {
        System.out.printf("[startup] %-22s ready%n", name);
        ready.countDown();
    }

    public boolean awaitAllReady(long timeout, TimeUnit unit) throws InterruptedException {
        return ready.await(timeout, unit);   // ALWAYS the timed variant in production
    }
}
