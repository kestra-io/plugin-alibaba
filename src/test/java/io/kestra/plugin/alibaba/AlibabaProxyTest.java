package io.kestra.plugin.alibaba;

import com.aliyun.teaopenapi.models.Config;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.net.Proxy;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class AlibabaProxyTest {
    @Inject
    private RunContextFactory runContextFactory;

    private static ProxyConfiguration.ProxyConfigurationBuilder proxy(Proxy.Type type) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(type))
            .address(Property.ofValue("proxy.example.com"))
            .port(Property.ofValue(3128));
    }

    private java.util.Optional<AlibabaProxy> render(ProxyConfiguration proxy) throws Exception {
        return AlibabaProxy.render(runContextFactory.of(Map.of()), proxy);
    }

    @Test
    void nullOrBlankAddressMeansNoProxy() throws Exception {
        assertThat(render(null).isPresent(), is(false));
        assertThat(render(ProxyConfiguration.builder().build()).isPresent(), is(false));
        assertThat(render(proxy(Proxy.Type.HTTP).address(Property.ofValue(" ")).build()).isPresent(), is(false));
    }

    @Test
    void addressWithDirectTypeIsRejected() {
        var e = assertThrows(IllegalArgumentException.class, () -> render(proxy(Proxy.Type.DIRECT).build()));
        assertThat(e.getMessage(), containsString("proxy.type"));

        var omitted = ProxyConfiguration.builder().address(Property.ofValue("proxy.example.com")).port(Property.ofValue(3128)).build();
        assertThrows(IllegalArgumentException.class, () -> render(omitted));
    }

    @Test
    void invalidPortIsRejected() {
        var missing = proxy(Proxy.Type.HTTP).port(null).build();
        assertThat(assertThrows(IllegalArgumentException.class, () -> render(missing)).getMessage(), containsString("proxy.port"));

        var outOfRange = proxy(Proxy.Type.HTTP).port(Property.ofValue(70000)).build();
        assertThat(assertThrows(IllegalArgumentException.class, () -> render(outOfRange)).getMessage(), containsString("proxy.port"));
    }

    @Test
    void malformedAddressIsRejectedWithoutEchoingCredentials() {
        for (var address : new String[]{"[2001:db8::1", "http://proxy.example.com", "kestra:s3cret@proxy.example.com", "proxy.example.com/path", "proxy.example.com:3128", "proxy example", "[1]", "[a]", "[:]", "[.]"}) {
            var malformed = proxy(Proxy.Type.HTTP).address(Property.ofValue(address)).username(Property.ofValue("kestra")).password(Property.ofValue("s3cret")).build();

            var e = assertThrows(IllegalArgumentException.class, () -> render(malformed), address);

            assertThat(e.getMessage(), containsString("proxy.address"));
            assertThat(e.getMessage(), not(containsString("s3cret")));
            assertThat(e.getMessage(), not(containsString("kestra")));
        }
    }

    @Test
    void hostNamesWithUnderscoresAreAccepted() throws Exception {
        for (var address : new String[]{"squid_proxy", "my_proxy.corp.local"}) {
            assertThat(address, render(proxy(Proxy.Type.HTTP).address(Property.ofValue(address)).build()).isPresent(), is(true));
        }
    }

    @Test
    void socksRejectsUnderscoreHostNamesThatTeaCannotParse() throws Exception {
        var rendered = render(proxy(Proxy.Type.SOCKS).address(Property.ofValue("squid_proxy")).build()).orElseThrow();

        var e = assertThrows(IllegalArgumentException.class, () -> rendered.apply(new Config()));

        assertThat(e.getMessage(), containsString("proxy.address"));
        assertThat(e.getMessage(), containsString("SOCKS"));
    }

    // built from parts so that the source holds no literal URL with inline credentials, which secret scanners flag
    private static String withUserInfo(String scheme, String hostAndPort) {
        return scheme + "://" + "kestra" + ":" + "s3cret" + "@" + hostAndPort;
    }

    @Test
    void ipv6AddressBetweenBracketsIsAccepted() throws Exception {
        assertThat(render(proxy(Proxy.Type.HTTP).address(Property.ofValue("[2001:db8::1]")).build()).isPresent(), is(true));
    }

    @Test
    void teaFailureMessagesAreRedacted() {
        var message = AlibabaProxy.redact("Unable to parse " + withUserInfo("http", "[2001:db8::1:3128") + " for proxy");

        assertThat(message, not(containsString("s3cret")));
        assertThat(message, not(containsString("kestra:")));
    }

    @Test
    void bareUserInfoIsRedacted() {
        var message = AlibabaProxy.redact("Invalid authority field: kestra:S3cret@[1]:3128");

        assertThat(message, not(containsString("S3cret")));
        assertThat(message, not(containsString("kestra")));
        assertThat(AlibabaProxy.redact("Connection to proxy.example.com:3128 refused"), is("Connection to proxy.example.com:3128 refused"));
    }

    @Test
    void teaAuthHintRequiresAProxyWithCredentials() {
        var redirectLoop = new RuntimeException("Too many follow-up requests: 21");

        assertThat(AlibabaProxy.isTeaAuthFailure(null, redirectLoop), is(false));
        assertThat(AlibabaProxy.isTeaAuthFailure(proxy(Proxy.Type.HTTP).build(), redirectLoop), is(false));
        assertThat(AlibabaProxy.isTeaAuthFailure(proxy(Proxy.Type.HTTP).username(Property.ofValue("kestra")).password(Property.ofValue("s3cret")).build(), redirectLoop), is(true));
    }

    @Test
    void usernameAndPasswordMustBeSetTogether() {
        var onlyUsername = proxy(Proxy.Type.HTTP).username(Property.ofValue("kestra")).build();
        assertThat(assertThrows(IllegalArgumentException.class, () -> render(onlyUsername)).getMessage(), containsString("together"));

        var onlyPassword = proxy(Proxy.Type.HTTP).password(Property.ofValue("s3cret")).build();
        assertThrows(IllegalArgumentException.class, () -> render(onlyPassword));
    }

    @Test
    void socksIsRejectedForApacheHttpClientServices() throws Exception {
        var rendered = render(proxy(Proxy.Type.SOCKS).build()).orElseThrow();

        assertThat(assertThrows(IllegalArgumentException.class, () -> rendered.apply(new com.aliyun.oss.ClientBuilderConfiguration())).getMessage(), containsString("OSS"));
        assertThat(assertThrows(IllegalArgumentException.class, () -> rendered.apply(new com.aliyun.mns.common.http.ClientConfiguration())).getMessage(), containsString("MNS"));
        assertThat(assertThrows(IllegalArgumentException.class, () -> rendered.apply(new com.aliyun.openservices.log.http.client.ClientConfiguration())).getMessage(), containsString("SLS"));
    }

    @Test
    void teaConfigGetsTheProxyUrlForHttpAndHttps() throws Exception {
        var config = new Config();
        render(proxy(Proxy.Type.HTTP).username(Property.ofValue("kestra")).password(Property.ofValue("s3cret")).build()).orElseThrow().apply(config);

        assertThat(config.getHttpProxy(), is(withUserInfo("http", "proxy.example.com:3128")));
        assertThat(config.getHttpsProxy(), is(withUserInfo("http", "proxy.example.com:3128")));
    }

    @Test
    void teaRejectsReservedCharactersWithoutEchoingTheValue() throws Exception {
        for (var reserved : new String[] {"p:ss", "p@ss", "p/ss", "p?ss", "p#ss", "p%ss"}) {
            var rendered = render(proxy(Proxy.Type.HTTP).username(Property.ofValue("kestra")).password(Property.ofValue(reserved)).build()).orElseThrow();

            var e = assertThrows(IllegalArgumentException.class, () -> rendered.apply(new Config()));

            assertThat(e.getMessage(), containsString("proxy.password"));
            assertThat(e.getMessage(), not(containsString(reserved)));
        }
    }

    @Test
    void teaSocksWithoutCredentialsUsesSocks5Proxy() throws Exception {
        var config = new Config();
        render(proxy(Proxy.Type.SOCKS).build()).orElseThrow().apply(config);

        assertThat(config.getSocks5Proxy(), is("socks5://proxy.example.com:3128"));

        var withCredentials = render(proxy(Proxy.Type.SOCKS).username(Property.ofValue("kestra")).password(Property.ofValue("s3cret")).build()).orElseThrow();
        assertThrows(IllegalArgumentException.class, () -> withCredentials.apply(new Config()));
    }

    @Test
    void toStringNeverContainsCredentials() throws Exception {
        var rendered = render(proxy(Proxy.Type.HTTP).username(Property.ofValue("kestra")).password(Property.ofValue("s3cret")).build()).orElseThrow();

        assertThat(rendered.toString(), not(containsString("s3cret")));
        assertThat(rendered.toString(), not(containsString("kestra")));
        assertThat(rendered.toString(), containsString("proxy.example.com:3128"));
    }

    @Test
    void javaNetProxyForMaxCompute() throws Exception {
        var rendered = render(proxy(Proxy.Type.HTTP).build()).orElseThrow();

        assertThat(rendered.toJavaNetProxy().type(), is(Proxy.Type.HTTP));
    }
}
