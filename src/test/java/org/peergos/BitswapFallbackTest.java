package org.peergos;

import io.ipfs.cid.Cid;
import io.ipfs.multihash.Multihash;
import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import org.junit.Test;
import org.peergos.blockstore.RamBlockstore;
import org.peergos.protocol.bitswap.*;
import org.peergos.protocol.dht.*;

import java.util.*;
import java.util.concurrent.CompletableFuture;

import static org.junit.Assert.*;

public class BitswapFallbackTest {
    @Test(timeout = 20000)
    public void providerCanCompleteTheOriginalWantAfterBroadcastTimeout() {
        var store = new RamBlockstore();
        byte[] data = {1, 2, 3};
        var cid = new RamBlockstore().put(data, Cid.Codec.Raw).join();
        var want = new Want(cid);
        var provider = PeerId.fromBase58("QmPZ9gcCEpqKTo6aq61g2nXGUhM4iCL3ewB6LDXZCtioEB");
        var providers = new RamProviderStore(10);
        providers.addProvider(cid, new PeerAddresses(Multihash.deserialize(provider.getBytes()), List.of()).toProtobuf());
        var routing = new KademliaEngine(new Multihash(Multihash.Type.sha2_256, new byte[32]),
                providers, new RamRecordStore(), Optional.empty());
        var dht = new Kademlia(routing, false, false, true);
        var engine = new BitswapEngine(store, (c, p, a) -> CompletableFuture.completedFuture(true),
                Bitswap.MAX_MESSAGE_SIZE);
        // Use the real want cache. Only the peer found through the DHT answers.
        var exchange = new Bitswap(engine) {
            @Override
            public List<CompletableFuture<HashedBlock>> get(List<Want> wants, Host host,
                                                           Set<PeerId> peers, boolean persist) {
                assertEquals(List.of(want), wants);
                var pending = engine.getWant(wants.get(0), persist);
                if (peers.contains(provider))
                    assertTrue("The broadcast timeout completed the shared want",
                            pending.complete(new HashedBlock(cid, data)));
                return List.of(pending);
            }
        };
        try {
            var result = new BitswapBlockService(null, exchange, dht).get(List.of(want), Set.of(), false);
            assertEquals(1, result.size());
            assertArrayEquals(data, result.get(0).block);
        } finally {
            dht.close();
        }
    }
}
