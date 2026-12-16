package io.kestra.plugin.alibaba.emr;

import com.aliyun.teaopenapi.models.Config;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.alibaba.AbstractConnection;
import io.kestra.plugin.alibaba.AlibabaProxy;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.net.URI;
import java.time.Duration;
import java.util.Locale;
import java.util.Set;

@SuperBuilder
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class EmrTask extends AbstractConnection {
    @Schema(
        title = "Workspace ID",
        description = "Existing EMR Serverless Spark workspace, for example `w-example`. Set `region` even with an endpoint override."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> workspaceId;

    static String value(RunContext runContext, Property<String> property) throws IllegalVariableEvaluationException {
        return runContext.render(property).as(String.class).orElse(null);
    }

    static String jobId(RunContext runContext, Property<String> property) throws IllegalVariableEvaluationException {
        var rId = required(runContext, property, "jobRunId");
        if (!rId.matches("jr-[a-zA-Z0-9_-]+")) {
            throw new IllegalArgumentException("Specify a jobRunId starting with jr-");
        }
        return rId;
    }

    final SparkApi connect(RunContext runContext) throws Exception {
        var rRegion = renderedRegion(runContext);
        var rWorkspace = required(runContext, workspaceId, "workspaceId");
        if (!rRegion.matches("[a-z0-9]+(?:-[a-z0-9]+)+") || !rWorkspace.matches("w-[a-zA-Z0-9-]+")) {
            throw new IllegalArgumentException("Use a region such as cn-hangzhou and a workspaceId starting with w-");
        }

        var rEndpoint = endpoint(rRegion, renderedEndpoint(runContext));
        var rReadTimeout = runContext.render(getTimeout()).as(Duration.class)
            .map(timeout -> timeout.multipliedBy(9).dividedBy(10))
            .orElse(Duration.ofSeconds(20));
        var config = new Config()
            .setAccessKeyId(renderedAccessKeyId(runContext))
            .setAccessKeySecret(renderedAccessKeySecret(runContext))
            .setSecurityToken(renderedSecurityToken(runContext))
            .setRegionId(rRegion)
            .setEndpoint(rEndpoint.getAuthority())
            .setProtocol(rEndpoint.getScheme().toUpperCase(Locale.ROOT))
            .setConnectTimeout(5000)
            .setReadTimeout((int) Math.clamp(rReadTimeout.toMillis(), 1, 20000));
        var rProxy = AlibabaProxy.render(runContext, proxy);
        rProxy.ifPresent(p -> p.apply(config));
        return new SparkApi(config, rWorkspace, runContext.logger(), proxy);
    }

    static URI endpoint(String region, String override) {
        if (override == null || override.isBlank()) {
            return URI.create("https://emr-serverless-spark." + region + ".aliyuncs.com");
        }
        try {
            var uri = URI.create(override);
            var host = uri.getHost();
            boolean local = host != null && Set.of("localhost", "127.0.0.1", "[::1]").contains(host);
            if (host != null && uri.getRawUserInfo() == null && uri.getRawQuery() == null && uri.getRawFragment() == null
                && (uri.getPath().isEmpty() || uri.getPath().equals("/"))
                && (uri.getPort() == -1 || (uri.getPort() > 0 && uri.getPort() <= 65535))
                && ("https".equalsIgnoreCase(uri.getScheme()) || (local && "http".equalsIgnoreCase(uri.getScheme())))) {
                return uri;
            }
        } catch (IllegalArgumentException ignored) {
            // A malformed URL may itself contain credentials.
        }
        throw new IllegalArgumentException("Use a trusted HTTPS service origin for endpointOverride. HTTP is limited to loopback.");
    }
}
