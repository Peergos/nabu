package org.peergos;

import com.sun.net.httpserver.HttpServer;
import io.ipfs.cid.Cid;
import org.junit.Test;
import org.peergos.client.NabuClient;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.Assert.*;

public class NabuClientFindProvidersTest {
    private static final String ID = "QmPZ9gcCEpqKTo6aq61g2nXGUhM4iCL3ewB6LDXZCtioEB";

    private List<PeerAddresses> lookup(String response) throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v0/dht/findprovs", exchange -> {
            byte[] bytes = (response + "\n").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            try (var out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        try {
            return new NabuClient("127.0.0.1", server.getAddress().getPort())
                    .timeout(3000).findProviders(Cid.decode(ID));
        } finally {
            server.stop(0);
        }
    }

    @Test
    public void emptyProviderObjectMeansNoProviders() throws IOException {
        assertTrue(lookup("{\"Responses\":{}}").isEmpty());
    }

    @Test
    public void missingResponsesMeansNoProviders() throws IOException {
        assertTrue(lookup("{}").isEmpty());
    }

    @Test
    public void validProviderIsStillReturned() throws IOException {
        var result = lookup("{\"Responses\":{\"ID\":\"" + ID + "\",\"Addrs\":[\"/ip4/127.0.0.1/tcp/4001\"]}}");
        assertEquals(1, result.size());
        assertEquals(ID, result.get(0).peerId.toBase58());
        assertEquals("/ip4/127.0.0.1/tcp/4001", result.get(0).addresses.get(0).toString());
    }
}
