package io.kestra.plugin.alibaba;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * In-process plain HTTP proxy that answers 407 until it receives the expected Basic credentials (none expected when
 * constructed without credentials), then forwards every request to the local target port whatever host it names.
 */
public final class TestProxy implements AutoCloseable {
    public static final String USERNAME = "kestra";
    public static final String PASSWORD = "s3cret";

    private static final Set<String> NOT_FORWARDED = Set.of(
        "host", "content-length", "connection", "keep-alive", "expect", "upgrade", "transfer-encoding", "proxy-authorization", "proxy-connection"
    );

    private final ServerSocket server;
    private final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    private final String expectedAuthorization;
    private final int targetPort;
    private final List<String> authenticated = new CopyOnWriteArrayList<>();
    private final List<String> rejected = new CopyOnWriteArrayList<>();

    private TestProxy(String expectedAuthorization, int targetPort) throws IOException {
        this.expectedAuthorization = expectedAuthorization;
        this.targetPort = targetPort;
        this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        var acceptor = new Thread(this::acceptLoop, "test-proxy");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    private void acceptLoop() {
        while (!server.isClosed()) {
            try {
                var socket = server.accept();
                var worker = new Thread(() -> serve(socket), "test-proxy-connection");
                worker.setDaemon(true);
                worker.start();
            } catch (IOException e) {
                return;
            }
        }
    }

    // A raw socket rather than HttpServer: HttpServer answers `Expect: 100-continue` before the handler runs, so the
    // client sends its one-shot body and cannot replay it after the 407, unlike with a real proxy.
    private void serve(Socket socket) {
        try (socket) {
            var in = new BufferedInputStream(socket.getInputStream());
            var out = new BufferedOutputStream(socket.getOutputStream());
            while (handle(in, out)) {
                out.flush();
            }
            out.flush();
        } catch (IOException | InterruptedException e) {
            // connection closed by the client
        }
    }

    private boolean handle(BufferedInputStream in, BufferedOutputStream out) throws IOException, InterruptedException {
        var requestLine = readLine(in);
        if (requestLine == null || requestLine.isEmpty()) {
            return false;
        }
        var parts = requestLine.split(" ");
        var headers = new LinkedHashMap<String, String>();
        String line;
        while ((line = readLine(in)) != null && !line.isEmpty()) {
            var colon = line.indexOf(':');
            headers.put(line.substring(0, colon).trim().toLowerCase(), line.substring(colon + 1).trim());
        }
        var expectsContinue = "100-continue".equalsIgnoreCase(headers.get("expect"));
        var request = parts[0] + " " + parts[1];

        if (expectedAuthorization != null && !expectedAuthorization.equals(headers.get("proxy-authorization"))) {
            rejected.add(request);
            if (!expectsContinue) {
                readBody(in, headers);
            }
            write(out, 407, "Proxy-Authenticate: Basic realm=\"kestra\"\r\n", new byte[0]);
            return true;
        }
        authenticated.add(request);

        if (expectsContinue) {
            out.write("HTTP/1.1 100 Continue\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            out.flush();
        }
        var body = readBody(in, headers);

        var uri = URI.create(parts[1]);
        var target = uri.getRawPath() + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
        var forward = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + targetPort + target))
            .method(parts[0], body.length == 0 ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(body));
        headers.forEach((name, value) ->
        {
            if (!NOT_FORWARDED.contains(name)) {
                forward.header(name, value);
            }
        });
        var response = client.send(forward.build(), HttpResponse.BodyHandlers.ofByteArray());
        var responseHeaders = new StringBuilder();
        response.headers().map().forEach((name, values) ->
        {
            if (!NOT_FORWARDED.contains(name.toLowerCase())) {
                values.forEach(value -> responseHeaders.append(name).append(": ").append(value).append("\r\n"));
            }
        });
        write(out, response.statusCode(), responseHeaders.toString(), response.body());
        return true;
    }

    private static byte[] readBody(InputStream in, Map<String, String> headers) throws IOException {
        if (!"chunked".equalsIgnoreCase(headers.get("transfer-encoding"))) {
            return in.readNBytes(Integer.parseInt(headers.getOrDefault("content-length", "0")));
        }
        var body = new ByteArrayOutputStream();
        int size;
        while ((size = Integer.parseInt(readLine(in).split(";")[0].trim(), 16)) > 0) {
            body.write(in.readNBytes(size));
            readLine(in);
        }
        readLine(in);
        return body.toByteArray();
    }

    private static void write(BufferedOutputStream out, int status, String headers, byte[] body) throws IOException {
        out.write(("HTTP/1.1 " + status + " X\r\n" + headers + "Content-Length: " + body.length + "\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1));
        out.write(body);
    }

    private static String readLine(InputStream in) throws IOException {
        var line = new StringBuilder();
        int c;
        while ((c = in.read()) != -1) {
            if (c == '\n') {
                return line.toString().stripTrailing();
            }
            line.append((char) c);
        }
        return line.isEmpty() ? null : line.toString();
    }

    public static TestProxy authenticated(int targetPort) throws IOException {
        var expected = "Basic " + Base64.getEncoder().encodeToString((USERNAME + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));
        return new TestProxy(expected, targetPort);
    }

    public static TestProxy open(int targetPort) throws IOException {
        return new TestProxy(null, targetPort);
    }

    public int port() {
        return server.getLocalPort();
    }

    /** Requests ("METHOD uri") that carried the expected credentials, or all requests for an open proxy. */
    public List<String> authenticatedRequests() {
        return authenticated;
    }

    public List<String> rejectedRequests() {
        return rejected;
    }

    public ProxyConfiguration configuration(String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(port()))
            .username(Property.ofValue(USERNAME))
            .password(Property.ofValue(password))
            .build();
    }

    public ProxyConfiguration configuration() {
        return configuration(PASSWORD);
    }

    public ProxyConfiguration configurationWithoutCredentials() {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(port()))
            .build();
    }

    @Override
    public void close() throws IOException {
        server.close();
    }
}
