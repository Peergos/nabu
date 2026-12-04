package org.peergos.net;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import io.ipfs.cid.Cid;
import io.ipfs.multihash.Multihash;
import org.peergos.*;
import org.peergos.util.HttpUtil;
import org.peergos.util.Logging;

import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Logger;
import java.util.stream.Collectors;

public class HttpProxyHandler extends Handler {
    private static final Logger LOG = Logging.LOG();

    private static final boolean LOGGING = true;

    private final HttpProxyService service;

    private static final String HTTP_REQUEST = "/http/";
    private static final Set<String> FRAMING_HEADERS = Set.of("content-length", "transfer-encoding", "connection");

    public HttpProxyHandler(HttpProxyService service) {
        this.service = service;
    }

    public void handleCallToAPI(HttpExchange httpExchange) {
        long t1 = System.currentTimeMillis();
        String path = httpExchange.getRequestURI().getPath();
        ProxyResponse response = null;
        int reqlen = 0;
        try {
            if (path.startsWith(HttpProxyService.API_URL)) {
                // /p2p/$target_node_id/http/$target_path
                path = path.substring(HttpProxyService.API_URL.length());
                int streamPathIndex = path.indexOf('/');
                if (streamPathIndex == -1) {
                    throw new IllegalStateException("Expecting p2p request to include path in url");
                }
                String peerId = path.substring(0, streamPathIndex);
                //Multihash targetNodeId = Multihash.deserialize(PeerId.fromBase58(peerId).getBytes());
                Multihash targetNodeId = Cid.decode(peerId);
                String targetPath = path.substring(streamPathIndex);
                if (!targetPath.startsWith(HTTP_REQUEST)) {
                    throw new IllegalStateException("Expecting path to be a http request");
                }
                targetPath = targetPath.substring(HTTP_REQUEST.length() - 1);
                byte[] body = read(httpExchange.getRequestBody());
                reqlen = body.length;
                Map<String, List<String>> reqQueryParams = HttpUtil.parseQuery(httpExchange.getRequestURI().getQuery());

                Map<String, List<String>> reqHeaders = httpExchange.getRequestHeaders().entrySet().stream()
                        .collect(Collectors.toUnmodifiableMap(
                                Map.Entry::getKey, e -> new LinkedList<>(e.getValue())));
                ProxyRequest request = new ProxyRequest(targetPath,
                        ProxyRequest.Method.valueOf(httpExchange.getRequestMethod()),
                        reqHeaders, reqQueryParams, body);
                response = service.proxyRequest(targetNodeId, request);
                Headers reponseHeaders = httpExchange.getResponseHeaders();
                for (Map.Entry<String, String> entry : response.headers.entrySet()) {
                    // the body is framed again here, so the remote's framing would contradict ours
                    if (FRAMING_HEADERS.contains(entry.getKey().toLowerCase()))
                        continue;
                    reponseHeaders.set(entry.getKey(), entry.getValue());
                }
                // a length of 0 means chunked here, so an empty body is -1
                httpExchange.sendResponseHeaders(response.statusCode, response.body.length == 0 ? -1 : response.body.length);
                httpExchange.getResponseBody().write(response.body);
                httpExchange.getResponseBody().flush();
            } else {
                throw new IllegalStateException("Unsupported request");
            }
        } catch (Exception e) {
            HttpUtil.replyError(httpExchange, e);
        } finally {
            httpExchange.close();
            long t2 = System.currentTimeMillis();
            if (LOGGING)
                LOG.info("P2P HTTP proxy handled " + httpExchange.getRequestURI() + " query in: " + (t2 - t1) + " mS" + (response != null ? (", response code http " + response.statusCode) : "") + (response != null ? (", req size: " + reqlen) + (", response size: " + response.body.length) : ""));
        }
    }
}
