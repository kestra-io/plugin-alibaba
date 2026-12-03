package io.kestra.plugin.alibaba;

import com.aliyun.openservices.log.exception.LogException;
import com.aliyun.teaopenapi.models.Config;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.runners.RunContext;

import java.net.InetSocketAddress;
import java.net.MalformedURLException;
import java.net.Proxy;
import java.net.URI;
import java.net.URL;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Rendered and validated {@link ProxyConfiguration}, applied to the client of each Alibaba Cloud SDK through its own proxy API.
 */
public final class AlibabaProxy {
    private static final String TEA_RESERVED_CHARACTERS = ":@/?#%";
    private static final Pattern HOST_PATTERN = Pattern.compile("[A-Za-z0-9._-]+|\\[[0-9A-Fa-f:.]+]");
    private static final String INVALID_ADDRESS = "`proxy.address` must be a host name or an IP address (an IPv6 address between brackets) without scheme, credentials, port or path: use `proxy.port`, `proxy.username` and `proxy.password` for the rest";
    private static final Pattern URL_USER_INFO_PATTERN = Pattern.compile("(?i)([a-z0-9+.-]+://)[^/@\\s]*@");
    // user info without a scheme, as in the JDK "Invalid authority field: user:pass@host:port"; only whitespace-delimited tokens so that ordinary text is left alone
    private static final Pattern BARE_USER_INFO_PATTERN = Pattern.compile("(?<!\\S)[^\\s/@]+@(?=\\S)");

    private final Proxy.Type type;
    private final String host;
    private final int port;
    private final String username;
    private final String password;

    private AlibabaProxy(Proxy.Type type, String host, int port, String username, String password) {
        this.type = type;
        this.host = host;
        this.port = port;
        this.username = username;
        this.password = password;
    }

    public static Optional<AlibabaProxy> render(RunContext runContext, ProxyConfiguration proxy) throws IllegalVariableEvaluationException {
        if (proxy == null) {
            return Optional.empty();
        }

        var rAddress = runContext.render(proxy.getAddress()).as(String.class).map(String::trim).filter(value -> !value.isEmpty()).orElse(null);
        if (rAddress == null) {
            return Optional.empty();
        }

        // Checked before any credential is attached: a malformed address would otherwise surface in an SDK exception message together with the proxy credentials
        if (!HOST_PATTERN.matcher(rAddress).matches()) {
            throw new IllegalArgumentException(INVALID_ADDRESS);
        }

        var rType = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        if (rType == Proxy.Type.DIRECT) {
            throw new IllegalArgumentException("`proxy.address` is set but `proxy.type` is DIRECT or omitted: set `proxy.type` to HTTP so the traffic goes through the proxy");
        }

        var rPort = runContext.render(proxy.getPort()).as(Integer.class).orElse(null);
        if (rPort == null || rPort < 1 || rPort > 65535) {
            throw new IllegalArgumentException("`proxy.port` must be between 1 and 65535 when `proxy.address` is set");
        }

        // Same URL Tea parses, minus the credentials, so that whatever the JDK would reject later fails here with a message free of them
        if (!isParsableByTea(rAddress, rPort)) {
            throw new IllegalArgumentException(INVALID_ADDRESS);
        }

        var rUsername = runContext.render(proxy.getUsername()).as(String.class).filter(value -> !value.isEmpty()).orElse(null);
        var rPassword = runContext.render(proxy.getPassword()).as(String.class).filter(value -> !value.isEmpty()).orElse(null);
        if ((rUsername == null) != (rPassword == null)) {
            throw new IllegalArgumentException("`proxy.username` and `proxy.password` must be set together");
        }

        return Optional.of(new AlibabaProxy(rType, rAddress, rPort, rUsername, rPassword));
    }

    // No java.net.URI check: it rejects `_` in host names (e.g. a Docker Compose service name) that Tea, HttpClient and InetSocketAddress all accept
    @SuppressWarnings("deprecation")
    private static boolean isParsableByTea(String address, int port) {
        try {
            var url = new URL("http://" + address + ":" + port);
            return url.getHost() != null && !url.getHost().isEmpty();
        } catch (MalformedURLException e) {
            return false;
        }
    }

    public void apply(com.aliyun.oss.ClientConfiguration configuration) {
        requireHttp("OSS");
        configuration.setProxyHost(host);
        configuration.setProxyPort(port);
        configuration.setProxyUsername(username);
        configuration.setProxyPassword(password);
    }

    public void apply(com.aliyun.mns.common.http.ClientConfiguration configuration) {
        requireHttp("MNS");
        configuration.setProxyHost(host);
        configuration.setProxyPort(port);
        configuration.setProxyUsername(username);
        configuration.setProxyPassword(password);
    }

    public void apply(com.aliyun.openservices.log.http.client.ClientConfiguration configuration) {
        requireHttp("SLS");
        configuration.setProxyHost(host);
        configuration.setProxyPort(port);
        configuration.setProxyUsername(username);
        configuration.setProxyPassword(password);
    }

    public void apply(Config config) {
        if (type == Proxy.Type.SOCKS) {
            if (username != null) {
                throw new IllegalArgumentException("`proxy.username` and `proxy.password` are not supported with `proxy.type: SOCKS` for Function Compute and ECS: use an HTTP proxy");
            }
            var socksUrl = "socks5://" + host + ":" + port;
            // Tea parses this with java.net.URI, whose getHost() is null for a `_` in the host name: it would then fail in InetSocketAddress with a misleading network error
            if (URI.create(socksUrl).getHost() == null) {
                throw new IllegalArgumentException("`proxy.address` cannot contain `_` with `proxy.type: SOCKS` for Function Compute and ECS: use an HTTP proxy or a host name without `_`");
            }
            config.setSocks5Proxy(socksUrl);
            return;
        }

        rejectReservedCharacters("proxy.username", username);
        rejectReservedCharacters("proxy.password", password);
        var credentials = username == null ? "" : username + ":" + password + "@";
        // Tea reads the credentials from the URL user info without decoding them
        var url = "http://" + credentials + host + ":" + port;
        config.setHttpProxy(url).setHttpsProxy(url);
    }

    public Proxy toJavaNetProxy() {
        if (username != null) {
            throw new IllegalArgumentException("`proxy.username` and `proxy.password` are not supported by MaxCompute, which only works with a proxy without authentication");
        }
        return new Proxy(type, new InetSocketAddress(host, port));
    }

    private void requireHttp(String service) {
        if (type != Proxy.Type.HTTP) {
            throw new IllegalArgumentException("`proxy.type: " + type + "` is not supported by " + service + ", only HTTP proxies are");
        }
    }

    private static void rejectReservedCharacters(String property, String value) {
        if (value == null) {
            return;
        }
        for (var c : TEA_RESERVED_CHARACTERS.toCharArray()) {
            if (value.indexOf(c) >= 0) {
                throw new IllegalArgumentException("`" + property + "` contains a character that Function Compute and ECS cannot send to a proxy (one of `" + TEA_RESERVED_CHARACTERS + "`): use a proxy account without it");
            }
        }
    }

    public static final String AUTH_FAILURE_HINT = "the proxy rejected the request (407): check `proxy.username` and `proxy.password`";

    /**
     * The Tea HTTP client (Function Compute, ECS) retries a 407 until it gives up, so the status never reaches the caller.
     * The same message comes from a redirect loop, hence the hint is only given when a proxy with credentials is configured.
     */
    public static boolean isTeaAuthFailure(ProxyConfiguration proxy, Throwable e) {
        return proxy != null && proxy.getAddress() != null && proxy.getUsername() != null
            && e.getMessage() != null && e.getMessage().contains("Too many follow-up requests");
    }

    /**
     * Copy of a Tea failure whose message cannot carry the user info of a proxy URL.
     */
    public static Throwable redacted(Throwable e) {
        var copy = new IllegalStateException(redact(e.getClass().getSimpleName() + ": " + e.getMessage()));
        copy.setStackTrace(e.getStackTrace());
        return copy;
    }

    public static String redact(String message) {
        if (message == null) {
            return null;
        }
        var withoutUrlUserInfo = URL_USER_INFO_PATTERN.matcher(message).replaceAll("$1<redacted>@");
        return BARE_USER_INFO_PATTERN.matcher(withoutUrlUserInfo).replaceAll("<redacted>@");
    }

    public static boolean isSlsAuthFailure(Throwable e) {
        for (var cause = e; cause != null; cause = cause.getCause()) {
            if (cause instanceof LogException logException && logException.GetHttpCode() == 407) {
                return true;
            }
        }
        return false;
    }

    @Override
    public String toString() {
        return "AlibabaProxy{type=" + type + ", address=" + host + ":" + port + "}";
    }
}
