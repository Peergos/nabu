package org.peergos;

import io.ipfs.cid.*;
import io.libp2p.core.*;
import org.peergos.protocol.dht.*;
import org.peergos.util.Logging;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import java.util.logging.*;
import java.util.stream.*;
import java.util.stream.Stream;

public class PeriodicBlockProvider {

    private static final Logger LOG = Logging.LOG();
    private final long reprovideIntervalMillis;
    private final Supplier<Stream<Cid>> getBlocks;
    private final Host us;
    private final Kademlia dht;
    private final BlockingDeque<Cid> newBlocksToPublish;

    public PeriodicBlockProvider(long reprovideIntervalMillis,
                                 Supplier<Stream<Cid>> getBlocks,
                                 Host us,
                                 Kademlia dht,
                                 BlockingDeque<Cid> newBlocksToPublish) {
        this.reprovideIntervalMillis = reprovideIntervalMillis;
        this.getBlocks = getBlocks;
        this.us = us;
        this.dht = dht;
        this.newBlocksToPublish = newBlocksToPublish;
    }

    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile CompletableFuture<Void> stopped = new CompletableFuture<>();
    private Thread reprovider;
    private Thread newBlockProvider;

    public synchronized void start() {
        if (running.get())
            return;
        stopped = new CompletableFuture<>();
        running.set(true);
        reprovider = new Thread(this::run, "CidReprovider");
        newBlockProvider = new Thread(this::provideNewBlocks, "NewCidProvider");
        reprovider.start();
        newBlockProvider.start();
    }

    public synchronized void stop() {
        if (!running.getAndSet(false))
            return;
        stopped.complete(null);
        reprovider.interrupt();
        newBlockProvider.interrupt();
    }

    public void run() {
        while (running.get()) {
            try {
                LOG.info("Starting block provider run");
                long t0 = System.currentTimeMillis();
                publish(getBlocks.get());
                long t1 = System.currentTimeMillis();
                LOG.info("Finished block provider run in " + (t1 - t0)/1_000 + "s");
                if (running.get())
                    Thread.sleep(reprovideIntervalMillis);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (Throwable e) {
                LOG.log(Level.WARNING, e.getMessage(), e);
            }
        }
    }

    public void provideNewBlocks() {
        while (running.get()) {
            try {
                Cid c = newBlocksToPublish.takeFirst();
                if (c != null) {
                    publish(Stream.of(c));
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (Throwable e) {
                LOG.log(Level.WARNING, e.getMessage(), e);
            }
        }
    }

    public void publish(Stream<Cid> blocks) {
        PeerAddresses ourAddrs = PeerAddresses.fromHost(us);

        List<CompletableFuture<Void>> published = blocks.parallel()
                .map(ref -> publish(ref, ourAddrs))
                .collect(Collectors.toList());
        // A peer may disconnect during shutdown without completing its publication.
        CompletableFuture.anyOf(stopped, CompletableFuture.allOf(
                published.toArray(CompletableFuture[]::new))).join();
    }

    public CompletableFuture<Void> publish(Cid h, PeerAddresses ourAddrs) {
        try {
            return dht.provideBlock(h, us, ourAddrs).exceptionally(t -> {
                LOG.fine("Couldn't provide block: " + t.getMessage());
                return null;
            });
        } catch (Throwable e) {
            LOG.fine("Couldn't provide block: " + e.getMessage());
            return CompletableFuture.completedFuture(null);
        }
    }
}
