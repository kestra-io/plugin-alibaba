package io.kestra.plugin.alibaba.emr;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import java.time.Duration;

@EqualsAndHashCode
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
@Getter
@NoArgsConstructor
@SuperBuilder
public abstract class MonitoredTask extends JobRunTask {
    @Schema(title = "Polling interval", description = "Delay between job status checks. Defaults to PT10S, minimum PT1S.")
    @PluginProperty(group = "execution")
    @Builder.Default
    private Property<Duration> pollInterval = Property.ofValue(Duration.ofSeconds(10));

    @Schema(title = "Cancel on kill", description = "Request remote cancellation when interrupted or killed. Defaults to true for SubmitJobRun and false for WaitForJobRun.")
    @PluginProperty(group = "reliability")
    private Property<Boolean> cancelOnKill;

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    private transient volatile SparkApi active;
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    private transient volatile boolean killed;
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    private transient volatile boolean stopping;

    protected abstract JobResult prepare(RunContext runContext, SparkApi api) throws Exception;
    protected abstract boolean ownsJob();

    @Override
    public final JobResult run(RunContext runContext) throws Exception {
        var rInterval = runContext.render(pollInterval).as(Duration.class).orElse(Duration.ofSeconds(10));
        if (rInterval.compareTo(Duration.ofSeconds(1)) < 0) {
            throw new IllegalArgumentException("pollInterval must be at least PT1S");
        }
        var api = connect(runContext);
        var links = linkOptions(runContext);
        boolean rCancelOnKill = runContext.render(cancelOnKill).as(Boolean.class).orElse(ownsJob());
        if (rCancelOnKill) {
            active = api;
        }
        try {
            checkStopped();
            var immediate = prepare(runContext, api);
            checkStopped();
            if (immediate != null) return immediate;
            String previous = null;
            while (true) {
                checkStopped();
                var result = api.describe(links);
                String state = result.state();
                if (!state.equals(previous)) {
                    runContext.logger().info("Spark job {} changed state to {}", result.jobRunId(), state);
                    previous = state;
                }
                switch (state) {
                    case "Success" -> { return result; }
                    case "Failed", "Cancelled", "CancelFailed" -> {
                        String code = result.errorCode() == null ? "" : " (code=" + result.errorCode() + ")";
                        throw new RunnableTaskException("Spark job " + result.jobRunId() + " " + state + code, result);
                    }
                    case "Pending", "Submitted", "Running", "Cancelling" -> Thread.sleep(rInterval);
                    default -> throw new RunnableTaskException(
                        "Unknown Spark state for " + result.jobRunId() + ": " + state, result);
                }
            }
        } catch (InterruptedException e) {
            if (!stopping && rCancelOnKill) api.cancel();
            throw e;
        } finally {
            if (rCancelOnKill && (killed || (!stopping && Thread.currentThread().isInterrupted()))) api.cancel();
            active = null;
            killed = false;
            stopping = false;
        }
    }

    protected final void checkStopped() throws InterruptedException {
        if (killed || stopping || Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Kestra stopped the Spark task");
        }
    }

    @Override
    public void kill() {
        killed = true;
        var api = active;
        if (api != null) api.cancel();
    }

    @Override
    public void stop() {
        // A worker shutdown alone is not an instruction to cancel the job.
        stopping = true;
    }
}
