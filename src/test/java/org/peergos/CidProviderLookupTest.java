package org.peergos;

import io.ipfs.cid.Cid;
import io.ipfs.multihash.Multihash;
import org.junit.Test;
import org.peergos.blockstore.RamBlockstore;
import org.peergos.protocol.dht.*;

import java.util.*;

import static org.junit.Assert.*;

public class CidProviderLookupTest {
    @Test
    public void cidV1FindsProvidersStoredByMultihashWithoutDuplicates() {
        var cid = new RamBlockstore().put(new byte[]{1, 2, 3}, Cid.Codec.Raw).join();
        var providers = new RamProviderStore(10);
        var peer = Multihash.fromBase58("QmPZ9gcCEpqKTo6aq61g2nXGUhM4iCL3ewB6LDXZCtioEB");
        var record = new PeerAddresses(peer, List.of()).toProtobuf();
        var engine = new KademliaEngine(new Multihash(Multihash.Type.sha2_256, new byte[32]),
                providers, new RamRecordStore(), Optional.empty());
        var dht = new Kademlia(engine, false, false, true);
        try {
            // ADD_PROVIDER carries the bare multihash, while callers can pass a CID.
            providers.addProvider(cid.bareMultihash(), record);
            assertEquals(peer, dht.findProviders(cid.bareMultihash(), null, 5).join().get(0).peerId);
            var found = dht.findProviders(cid, null, 5).join();
            assertEquals(1, found.size());
            assertEquals(peer, found.get(0).peerId);

            providers.addProvider(cid, record);
            assertEquals(1, dht.findProviders(cid, null, 5).join().size());
        } finally {
            dht.close();
        }
    }
}
