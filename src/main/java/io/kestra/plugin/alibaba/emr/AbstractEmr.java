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

import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

@SuperBuilder
@Getter
@NoArgsConstructor
@EqualsAndHashCode
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
public abstract class AbstractEmr extends AbstractConnection implements RunnableTask<AbstractEmr.Output> {
    @Schema(
        title = "Workspace ID",
        description = """
            ID of an existing EMR Serverless Spark workspace in the specified region.
            """
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> workspaceId;

    @Schema(
        title = "Polling interval",
        description = """
            Delay between status checks. Defaults to PT10S. Minimum PT1S.
            """
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Duration> pollInterval = Property.ofValue(Duration.ofSeconds(10));

    @Schema(
        title = "Cancel on kill",
        description = """
            Request cancellation when Kestra kills the task. Defaults to true for SubmitJobRun and false for WaitForJobRun.
            """
    )
    @PluginProperty(group = "execution")
    private Property<Boolean> cancelOnKill;

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @Builder.Default
    private final AtomicReference<Runnable> killable = new AtomicReference<>();

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @Builder.Default
    private final AtomicBoolean isKilled = new AtomicBoolean();

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @Builder.Default
    private final CountDownLatch stopped = new CountDownLatch(1);

    protected abstract boolean ownsJob();

    protected abstract Output execute(RunContext runContext, SparkJob job) throws Exception;

    @Override
    public final Output run(RunContext runContext) throws Exception {
        var regionId = rRegion(runContext, this);
        var workspace = required(runContext, workspaceId, "workspaceId");
        var interval = runContext.render(pollInterval).as(Duration.class).orElse(Duration.ofSeconds(10));
        if (interval.compareTo(Duration.ofSeconds(1)) < 0) {
            throw new IllegalArgumentException("pollInterval must be at least PT1S");
        }
        var cancel = runContext.render(cancelOnKill).as(Boolean.class).orElse(ownsJob());
        var job = new SparkJob(client(runContext, regionId), regionId, workspace, interval, cancel, runContext.logger(), stopped);
        killable.set(job::cancel);
        try {
            if (isKilled.get() || stopped.getCount() == 0 || Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Kestra stopped the Spark task");
            }
            return execute(runContext, job);
        } catch (InterruptedException e) {
            if (stopped.getCount() != 0) job.cancel();
            throw e;
        } finally {
            killable.set(null);
            // A kill during StartJobRun can precede the response containing the job ID.
            if (isKilled.get() || (stopped.getCount() != 0 && Thread.currentThread().isInterrupted())) {
                job.cancel();
            }
        }
    }

    @Override
    public void kill() {
        if (isKilled.compareAndSet(false, true)) {
            stopped.countDown();
            var action = killable.getAndSet(null);
            if (action != null) action.run();
        }
    }

    @Override
    public void stop() {
        // Worker shutdown alone must leave the remote job running.
        stopped.countDown();
    }

    private Client client(RunContext runContext, String regionId) throws Exception {
        var readTimeout = runContext.render(getTimeout()).as(Duration.class)
            .map(timeout -> timeout.multipliedBy(9).dividedBy(10))
            .orElse(Duration.ofSeconds(30));
        var config = new Config()
            .setAccessKeyId(renderedAccessKeyId(runContext))
            .setAccessKeySecret(renderedAccessKeySecret(runContext))
            .setSecurityToken(renderedSecurityToken(runContext))
            .setRegionId(regionId)
            .setConnectTimeout(5000)
            .setReadTimeout((int) Math.clamp(readTimeout.toMillis(), 1, Integer.MAX_VALUE));
        var endpoint = rEndpointOverride(runContext, this);
        if (endpoint == null) {
            config.setEndpoint("emr-serverless-spark." + regionId + ".aliyuncs.com");
        } else {
            if (endpoint.getUserInfo() != null || endpoint.getQuery() != null || endpoint.getFragment() != null
                || !(endpoint.getPath().isEmpty() || endpoint.getPath().equals("/"))) {
                throw new IllegalArgumentException("Use an HTTP or HTTPS origin without credentials for endpointOverride");
            }
            config.setEndpoint(endpoint.getAuthority()).setProtocol(endpoint.getScheme().toLowerCase(Locale.ROOT));
        }
        AlibabaProxy.render(runContext, proxy).ifPresent(p -> p.apply(config));
        return new Client(config);
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Spark job run ID",
            description = """
                Pass this value to WaitForJobRun to monitor an asynchronous submission.
                """
        )
        private final String jobRunId;

        @Schema(
            title = "Job state",
            description = """
                An asynchronous submission returns Submitted. A completed job returns its EMR state.
                """
        )
        private final String state;

        @Schema(title = "State change reason code reported by EMR")
        private final String errorCode;
    }
}
