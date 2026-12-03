package io.kestra.plugin.alibaba;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.alibaba.ecs.List;
import io.kestra.plugin.alibaba.fc.Invoke;
import io.kestra.plugin.alibaba.mns.Publish;
import io.kestra.plugin.alibaba.oss.CreateBucket;
import io.kestra.plugin.alibaba.oss.Downloads;
import io.kestra.plugin.alibaba.oss.Trigger;
import io.kestra.plugin.alibaba.sls.Query;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.Proxy;
import java.util.Map;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.put;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class ProxyTest {
    // not resolvable: a request only reaches WireMock when it goes through the proxy
    private static final String HOST = "alibaba.test";

    private static WireMockServer wireMock;

    @Inject
    private RunContextFactory runContextFactory;

    @BeforeAll
    static void startServer() {
        wireMock = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        wireMock.start();
    }

    @AfterAll
    static void stopServer() {
        wireMock.stop();
    }

    @BeforeEach
    void reset() {
        wireMock.resetAll();
    }

    private static String endpoint() {
        return "http://" + HOST + ":" + wireMock.port();
    }

    @Test
    void ossThroughAuthenticatedProxy() throws Exception {
        wireMock.stubFor(put(urlPathMatching("/my-bucket/?")).willReturn(aResponse().withStatus(200)));

        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var output = ossTask(proxy.configuration()).run(runContextFactory.of(Map.of()));

            assertThat(output.getBucket(), is("my-bucket"));
            assertThat(proxy.authenticatedRequests(), hasSize(1));
            assertThat(proxy.authenticatedRequests().getFirst(), containsString(HOST));
        }
    }

    @Test
    void ossWithoutProxyDoesNotBlameTheProxyWhenTheResponseIsNotFromOss() throws Exception {
        wireMock.stubFor(put(urlPathMatching("/my-bucket/?")).willReturn(aResponse().withStatus(502).withBody("bad gateway")));

        var task = CreateBucket.builder()
            .id(IdUtils.create())
            .type(CreateBucket.class.getName())
            .accessKeyId(Property.ofValue("test-id"))
            .accessKeySecret(Property.ofValue("test-secret"))
            .endpointOverride(Property.ofValue("http://localhost:" + wireMock.port()))
            .pathStyleAccess(Property.ofValue(true))
            .bucket(Property.ofValue("my-bucket"))
            .build();

        var e = assertThrows(Exception.class, () -> task.run(runContextFactory.of(Map.of())));

        assertThat(e.getMessage(), containsString("endpointOverride"));
        assertThat(e.getMessage(), not(containsString("proxy")));
    }

    @Test
    void functionComputeRejectsMalformedProxyAddressWithoutLeakingCredentials() throws Exception {
        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var malformed = ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofValue("[2001:db8::1"))
                .port(Property.ofValue(3128))
                .username(Property.ofValue(TestProxy.USERNAME))
                .password(Property.ofValue(TestProxy.PASSWORD))
                .build();

            var e = assertThrows(Exception.class, () -> invokeTask(malformed).run(runContextFactory.of(Map.of())));

            assertThat(fullMessage(e), containsString("proxy.address"));
            assertThat(fullMessage(e), not(containsString(TestProxy.PASSWORD)));
            assertThat(fullMessage(e), not(containsString(TestProxy.USERNAME)));
        }
    }

    @Test
    void ossFailsWithWrongPasswordWithoutLeakingIt() throws Exception {
        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var task = ossTask(proxy.configuration("wrong-password"));

            var e = assertThrows(Exception.class, () -> task.run(runContextFactory.of(Map.of())));

            assertThat(proxy.authenticatedRequests(), empty());
            assertThat(proxy.rejectedRequests(), not(empty()));
            assertThat(fullMessage(e), not(containsString("wrong-password")));
            assertThat(e.getMessage(), containsString("proxy"));
        }
    }

    @Test
    void mnsFailsWithWrongPasswordWithoutLeakingIt() throws Exception {
        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var task = Publish.builder()
                .id(IdUtils.create())
                .type(Publish.class.getName())
                .accessKeyId(Property.ofValue("test-id"))
                .accessKeySecret(Property.ofValue("test-secret"))
                .region(Property.ofValue("cn-hangzhou"))
                .endpointOverride(Property.ofValue(endpoint()))
                .proxy(proxy.configuration("wrong-password"))
                .queue(Property.ofValue("orders"))
                .from(java.util.List.of(Map.of("data", "hello")))
                .build();

            var e = assertThrows(Exception.class, () -> task.run(runContextFactory.of(Map.of())));

            assertThat(proxy.authenticatedRequests(), empty());
            assertThat(fullMessage(e), not(containsString("wrong-password")));
            assertThat(e.getMessage(), containsString("proxy"));
        }
    }

    @Test
    void ecsFailsWithWrongPasswordWithoutLeakingIt() throws Exception {
        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var task = List.builder()
                .id(IdUtils.create())
                .type(List.class.getName())
                .accessKeyId(Property.ofValue("test-id"))
                .accessKeySecret(Property.ofValue("test-secret"))
                .region(Property.ofValue("cn-hangzhou"))
                .endpointOverride(Property.ofValue(endpoint()))
                .proxy(proxy.configuration("wrong-password"))
                .build();

            var e = assertThrows(Exception.class, () -> task.run(runContextFactory.of(Map.of())));

            assertThat(proxy.authenticatedRequests(), empty());
            assertThat(fullMessage(e), not(containsString("wrong-password")));
            assertThat(e.getMessage(), containsString("proxy"));
        }
    }

    @Test
    void slsFailsWithWrongPasswordWithoutLeakingIt() throws Exception {
        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var task = Query.builder()
                .id(IdUtils.create())
                .type(Query.class.getName())
                .accessKeyId(Property.ofValue("ak"))
                .accessKeySecret(Property.ofValue("sk"))
                .endpointOverride(Property.ofValue(endpoint()))
                .proxy(proxy.configuration("wrong-password"))
                .project(Property.ofValue("test-project"))
                .logstore(Property.ofValue("test-logstore"))
                .build();

            var e = assertThrows(Exception.class, () -> task.run(runContextFactory.of(Map.of())));

            assertThat(proxy.authenticatedRequests(), empty());
            assertThat(fullMessage(e), not(containsString("wrong-password")));
            assertThat(e.getMessage(), containsString("proxy"));
        }
    }

    @Test
    void mnsThroughAuthenticatedProxy() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo("/queues/orders/messages")).willReturn(aResponse()
            .withStatus(201)
            .withHeader("Content-Type", "text/xml")
            .withBody("""
                <?xml version="1.0" encoding="UTF-8"?>
                <Messages xmlns="http://mns.aliyuncs.com/doc/v1">
                  <Message><MessageId>id-0</MessageId><MessageBodyMD5>00</MessageBodyMD5></Message>
                </Messages>
                """)));

        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var output = Publish.builder()
                .id(IdUtils.create())
                .type(Publish.class.getName())
                .accessKeyId(Property.ofValue("test-id"))
                .accessKeySecret(Property.ofValue("test-secret"))
                .region(Property.ofValue("cn-hangzhou"))
                .endpointOverride(Property.ofValue(endpoint()))
                .proxy(proxy.configuration())
                .queue(Property.ofValue("orders"))
                .from(java.util.List.of(Map.of("data", "hello")))
                .build()
                .run(runContextFactory.of(Map.of()));

            assertThat(output.getMessagesCount(), is(1));
            assertThat(proxy.authenticatedRequests(), hasSize(1));
        }
    }

    @Test
    void slsThroughAuthenticatedProxy() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo("/logstores/test-logstore/logs"))
            .willReturn(aResponse().withHeader("Content-Type", "application/json")
                .withHeader("x-log-count", "1").withHeader("x-log-progress", "Complete")
                .withBody("""
                    {"meta":{"progress":"Complete"},"data":[{"__time__":"1609459200","__source__":"host","message":"First error"}]}
                    """)));

        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var output = Query.builder()
                .id(IdUtils.create())
                .type(Query.class.getName())
                .accessKeyId(Property.ofValue("ak"))
                .accessKeySecret(Property.ofValue("sk"))
                .endpointOverride(Property.ofValue(endpoint()))
                .proxy(proxy.configuration())
                .project(Property.ofValue("test-project"))
                .logstore(Property.ofValue("test-logstore"))
                .build()
                .run(runContextFactory.of(Map.of()));

            assertThat(output.getCount(), is(1L));
            assertThat(proxy.authenticatedRequests(), hasSize(1));
        }
    }

    @Test
    void functionComputeThroughAuthenticatedProxy() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo("/2023-03-30/functions/resize-image/invocations"))
            .willReturn(aResponse().withStatus(200).withHeader("x-fc-request-id", "req-1").withBody("{\"resized\":true}")));

        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var output = invokeTask(proxy.configuration()).run(runContextFactory.of(Map.of()));

            assertThat(output.getBody(), is("{\"resized\":true}"));
            assertThat(proxy.authenticatedRequests(), hasSize(1));
            assertThat(proxy.authenticatedRequests().getFirst(), containsString(HOST));
        }
    }

    @Test
    void functionComputeFailsWithWrongPasswordWithoutLeakingIt() throws Exception {
        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var task = invokeTask(proxy.configuration("wrong-password"));

            var e = assertThrows(Exception.class, () -> task.run(runContextFactory.of(Map.of())));

            assertThat(proxy.authenticatedRequests(), empty());
            assertThat(fullMessage(e), not(containsString("wrong-password")));
            assertThat(e.getMessage(), containsString("proxy"));
        }
    }

    @Test
    void ecsThroughAuthenticatedProxy() throws Exception {
        wireMock.stubFor(any(urlPathEqualTo("/")).willReturn(aResponse()
            .withStatus(200)
            .withHeader("Content-Type", "application/json")
            .withBody("""
                {"RequestId":"req-1","NextToken":"","Instances":{"Instance":[{"InstanceId":"i-1","InstanceName":"web-1","Status":"Running"}]}}
                """)));

        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var output = List.builder()
                .id(IdUtils.create())
                .type(List.class.getName())
                .accessKeyId(Property.ofValue("test-id"))
                .accessKeySecret(Property.ofValue("test-secret"))
                .region(Property.ofValue("cn-hangzhou"))
                .endpointOverride(Property.ofValue(endpoint()))
                .proxy(proxy.configuration())
                .build()
                .run(runContextFactory.of(Map.of()));

            assertThat(output.getSize(), is(1L));
            assertThat(proxy.authenticatedRequests(), hasSize(1));
        }
    }

    @Test
    void ossTriggerPassesTheProxyToTheTask() throws Exception {
        wireMock.stubFor(get(urlPathMatching("/my-bucket/?")).willReturn(aResponse().withStatus(200).withBody(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>my-bucket</Name><Prefix></Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>")));

        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            var trigger = Trigger.builder()
                .id(IdUtils.create())
                .type(Trigger.class.getName())
                .accessKeyId(Property.ofValue("test-id"))
                .accessKeySecret(Property.ofValue("test-secret"))
                .endpointOverride(Property.ofValue(endpoint()))
                .proxy(proxy.configuration())
                .pathStyleAccess(Property.ofValue(true))
                .bucket(Property.ofValue("my-bucket"))
                .action(Property.ofValue(Downloads.Action.DELETE))
                .build();
            var context = TestsUtils.mockTrigger(runContextFactory, trigger);

            assertThat(trigger.evaluate(context.getKey(), context.getValue()).isPresent(), is(false));
            assertThat(proxy.authenticatedRequests(), hasSize(1));
        }
    }

    @Test
    void maxComputeThroughProxyWithoutAuthentication() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo("/projects/analytics/instances"))
            .willReturn(aResponse().withStatus(200).withHeader("Location", "/projects/analytics/instances/instance-1")
                .withBody("<Instance><Tasks><Task Type=\"SQL\"><Name>sql</Name><Status>Success</Status><Result/></Task></Tasks></Instance>")));
        wireMock.stubFor(get(urlPathEqualTo("/projects/analytics/instances/instance-1"))
            .willReturn(aResponse().withHeader("Content-Type", "application/xml").withBody("""
                <Instance><Status>Terminated</Status><Tasks><Task Type="SQL"><Name>sql</Name><Status>Success</Status></Task></Tasks></Instance>
                """)));

        try (var proxy = TestProxy.open(wireMock.port())) {
            maxComputeQuery(proxy.configurationWithoutCredentials()).run(runContextFactory.of(Map.of()));

            assertThat(proxy.authenticatedRequests(), not(empty()));
            assertThat(proxy.authenticatedRequests().getFirst(), containsString(HOST));
        }
    }

    @Test
    void maxComputeRejectsProxyCredentials() throws Exception {
        try (var proxy = TestProxy.open(wireMock.port())) {
            var task = maxComputeQuery(proxy.configuration());

            var e = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of(Map.of())));

            assertThat(e.getMessage(), containsString("MaxCompute"));
            assertThat(e.getMessage(), containsString("proxy.username"));
            assertThat(e.getMessage(), not(containsString(TestProxy.PASSWORD)));
            wireMock.verify(0, anyRequestedFor(anyUrl()));
            assertThat(proxy.authenticatedRequests(), empty());
        }
    }

    @Test
    void taskToStringDoesNotPrintTheProxyPassword() throws Exception {
        try (var proxy = TestProxy.authenticated(wireMock.port())) {
            assertThat(ossTask(proxy.configuration()).toString(), not(containsString(TestProxy.PASSWORD)));
        }
    }

    @Test
    void withoutProxyTheRequestGoesDirect() throws Exception {
        wireMock.stubFor(put(urlPathMatching("/my-bucket/?")).willReturn(aResponse().withStatus(200)));

        var task = CreateBucket.builder()
            .id(IdUtils.create())
            .type(CreateBucket.class.getName())
            .accessKeyId(Property.ofValue("test-id"))
            .accessKeySecret(Property.ofValue("test-secret"))
            .endpointOverride(Property.ofValue("http://127.0.0.1:" + wireMock.port()))
            .pathStyleAccess(Property.ofValue(true))
            .bucket(Property.ofValue("my-bucket"))
            .build();

        assertThat(task.run(runContextFactory.of(Map.of())).getBucket(), is("my-bucket"));
    }

    private static CreateBucket ossTask(ProxyConfiguration proxy) {
        return CreateBucket.builder()
            .id(IdUtils.create())
            .type(CreateBucket.class.getName())
            .accessKeyId(Property.ofValue("test-id"))
            .accessKeySecret(Property.ofValue("test-secret"))
            .endpointOverride(Property.ofValue(endpoint()))
            .proxy(proxy)
            .pathStyleAccess(Property.ofValue(true))
            .bucket(Property.ofValue("my-bucket"))
            .build();
    }

    private static Invoke invokeTask(ProxyConfiguration proxy) {
        return Invoke.builder()
            .id(IdUtils.create())
            .type(Invoke.class.getName())
            .accessKeyId(Property.ofValue("test-id"))
            .accessKeySecret(Property.ofValue("test-secret"))
            .endpointOverride(Property.ofValue(endpoint()))
            .proxy(proxy)
            .functionName(Property.ofValue("resize-image"))
            .payload(Property.ofValue(Map.of("key", "landing/photo.png")))
            .build();
    }

    private static io.kestra.plugin.alibaba.maxcompute.Query maxComputeQuery(ProxyConfiguration proxy) {
        return io.kestra.plugin.alibaba.maxcompute.Query.builder()
            .id(IdUtils.create())
            .type(io.kestra.plugin.alibaba.maxcompute.Query.class.getName())
            .accessKeyId(Property.ofValue("ak"))
            .accessKeySecret(Property.ofValue("sk"))
            .endpointOverride(Property.ofValue(endpoint()))
            .proxy(proxy)
            .project(Property.ofValue("analytics"))
            .sql(Property.ofValue("SELECT id FROM t"))
            .build();
    }

    private static String fullMessage(Throwable e) {
        var message = new StringBuilder();
        for (var cause = e; cause != null; cause = cause.getCause()) {
            message.append(cause).append('\n');
        }
        return message.toString();
    }
}
