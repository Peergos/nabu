package org.peergos;

import io.ipfs.cid.Cid;
import io.ipfs.multiaddr.MultiAddress;
import org.peergos.blockstore.RamBlockstore;
import org.peergos.config.IdentitySection;
import org.peergos.protocol.dht.RamRecordStore;
import org.peergos.protocol.http.HttpProtocol;

import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.CompletableFuture;

public class EmbeddedIpfsStopTest {
    @org.junit.Test
    public void stopAllowsJvmExit() throws Exception {
        var log = java.nio.file.Files.createTempFile("nabu-stop", ".log");
        try {
            var child = new ProcessBuilder(
                    java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("java.class.path"), EmbeddedIpfsStopTest.class.getName())
                    .redirectErrorStream(true).redirectOutput(log.toFile()).start();
            try {
                if (!child.waitFor(20, java.util.concurrent.TimeUnit.SECONDS))
                    org.junit.Assert.fail("JVM did not exit\n" + java.nio.file.Files.readString(log));
                var output = java.nio.file.Files.readString(log);
                org.junit.Assert.assertEquals(output, 0, child.exitValue());
                org.junit.Assert.assertTrue(output, output.contains("STOP_RETURNED"));
            } finally {
                if (child.isAlive()) child.destroyForcibly().waitFor();
            }
        } finally {
            java.nio.file.Files.deleteIfExists(log);
        }
    }

    public static void main(String[] args) throws Exception {
        var builder = new HostBuilder(new RamAddressBook()).generateIdentity();
        var blocks = new RamBlockstore();
        byte[] data = {1, 2, 3};
        var cid = blocks.put(data, Cid.Codec.Raw).join();
        var target = new InetSocketAddress("127.0.0.1", 10000);
        // Exercise the DHT executor without contacting a public bootstrap node.
        var bootstrapId = new HostBuilder(new RamAddressBook()).generateIdentity().getPeerId();
        var bootstrap = new MultiAddress("/ip4/127.0.0.1/tcp/0/p2p/" + bootstrapId.toBase58());
        var ipfs = EmbeddedIpfs.build(new RamRecordStore(), blocks, true,
                List.of(new MultiAddress("/ip4/127.0.0.1/tcp/0")), List.of(bootstrap),
                new IdentitySection(builder.getPrivateKey().bytes(), builder.getPeerId()),
                (a, b, c) -> CompletableFuture.completedFuture(true),
                Optional.of((peer, req, h) -> HttpProtocol.proxyRequest(req, target, h, peer.remotePeerId())));
        try {
            ipfs.start(false);
            var result = ipfs.getBlocks(List.of(new Want(cid)), Set.of(), true);
            if (!Arrays.equals(data, result.get(0).block))
                throw new AssertionError("Wrong block");
        } finally {
            ipfs.stop().join();
        }
        System.out.println("STOP_RETURNED");
    }
}
