package io.kestra.plugin.alibaba.emr;

import com.aliyun.emr_serverless_spark20230808.Client;
import com.aliyun.teaopenapi.models.Config;
import com.fasterxml.jackson.annotation.JsonIgnore;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.alibaba.AbstractConnection;
import io.kestra.plugin.alibaba.AlibabaProxy;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.AccessLevel;
import lombok.Builder;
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
@Getter
@NoArgsConstructor
@EqualsAndHashCode
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
public abstract class AbstractEmr extends AbstractConnection implements RunnableTask<JobResult> {
    @Schema(title = "Workspace ID", description = "ID of an existing EMR Serverless Spark workspace in the specified region.")
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> workspaceId;

    @Schema(title = "Polling interval", description = "Delay between status checks. Defaults to PT10S. Minimum PT1S.")
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Duration> pollInterval = Property.ofValue(Duration.ofSeconds(10));

    @Schema(title = "Cancel on kill", description = "Request cancellation when Kestra kills the task. Defaults to true for SubmitJobRun and false for WaitForJobRun.")
    @PluginProperty(group = "execution")
    private Property<Boolean> cancelOnKill;

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    private transient volatile SparkJob active;
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    private transient volatile boolean killed;
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    private transient volatile boolean stopping;

    protected abstract boolean ownsJob();

    protected abstract JobResult execute(RunContext runContext, SparkJob job) throws Exception;

    @Override
    public final JobResult run(RunContext runContext) throws Exception {
        var rRegion = renderedRegion(runContext);
        var rWorkspace = required(runContext, workspaceId, "workspaceId");
        if (!rRegion.matches("[a-z0-9]+(?:-[a-z0-9]+)+") || !rWorkspace.matches("w-[a-zA-Z0-9-]+")) {
            throw new IllegalArgumentException("Expected a region such as cn-hangzhou and a workspaceId starting with w-");
        }
        var rInterval = runContext.render(pollInterval).as(Duration.class).orElse(Duration.ofSeconds(10));
        if (rInterval.compareTo(Duration.ofSeconds(1)) < 0) {
            throw new IllegalArgumentException("pollInterval must be at least PT1S");
        }
        var rCancel = runContext.render(cancelOnKill).as(Boolean.class).orElse(ownsJob());
        var job = new SparkJob(client(runContext, rRegion), rRegion, rWorkspace, rInterval, rCancel, runContext.logger());
        active = job;
        try {
            if (killed || stopping || Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Kestra stopped the Spark task");
            }
            return execute(runContext, job);
        } catch (InterruptedException e) {
            if (!stopping) job.cancel();
            throw e;
        } finally {
            // A kill during StartJobRun can arrive before EMR returns the ID.
            if (killed || (!stopping && Thread.currentThread().isInterrupted())) job.cancel();
            active = null;
            killed = false;
            stopping = false;
        }
    }

    @Override
    public void kill() {
        killed = true;
        var job = active;
        if (job != null) {
            job.stopWaiting();
            job.cancel();
        }
    }

    @Override
    public void stop() {
        // A worker shutdown alone should leave the remote job running.
        stopping = true;
        var job = active;
        if (job != null) job.stopWaiting();
    }

    private Client client(RunContext runContext, String rRegion) throws Exception {
        var endpoint = endpoint(rRegion, renderedEndpoint(runContext));
        var config = new Config()
            .setAccessKeyId(renderedAccessKeyId(runContext))
            .setAccessKeySecret(renderedAccessKeySecret(runContext))
            .setSecurityToken(renderedSecurityToken(runContext))
            .setRegionId(rRegion)
            .setEndpoint(endpoint.getAuthority())
            .setProtocol(endpoint.getScheme().toUpperCase(Locale.ROOT))
            .setConnectTimeout(5000)
            .setReadTimeout(20000);
        AlibabaProxy.render(runContext, proxy).ifPresent(p -> p.apply(config));
        return new Client(config);
    }

    private static URI endpoint(String region, String override) {
        if (override == null || override.isBlank()) {
            return URI.create("https://emr-serverless-spark." + region + ".aliyuncs.com");
        }
        try {
            var uri = URI.create(override);
            var host = uri.getHost();
            if (host != null && uri.getRawUserInfo() == null && uri.getRawQuery() == null && uri.getRawFragment() == null
                && (uri.getRawPath().isEmpty() || uri.getRawPath().equals("/"))
                && (uri.getPort() == -1 || (uri.getPort() > 0 && uri.getPort() <= 65535))
                && ("https".equalsIgnoreCase(uri.getScheme()) || ("http".equalsIgnoreCase(uri.getScheme())
                    && Set.of("localhost", "127.0.0.1", "[::1]").contains(host)))) {
                return uri;
            }
        } catch (IllegalArgumentException ignored) {
            // The invalid URL itself may contain secrets.
        }
        throw new IllegalArgumentException("Use a trusted HTTPS origin for endpointOverride. HTTP is limited to loopback.");
    }
}
