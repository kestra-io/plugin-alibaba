package io.kestra.plugin.alibaba.emr;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.time.Duration;

@SuperBuilder
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Get an EMR Serverless Spark job",
    description = "Return the current job state, resource queue and run times. A failed or cancelled Spark job is a valid query result. Use this task to refresh the temporary Spark UI or History Server link."
)
@Plugin(
    examples = {
        @Example(
            title = "Wait up to 30 seconds for a Spark UI link",
            full = true,
            code = """
                id: emr_get_job_run
                namespace: company.team

                tasks:
                  - id: get_job_run
                    type: io.kestra.plugin.alibaba.emr.GetJobRun
                    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
                    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
                    region: cn-hangzhou
                    workspaceId: w-example
                    jobRunId: jr-example
                    waitForWebUI: PT30S
                """
        )
    }
)
public class GetJobRun extends JobRunTask {
    @Schema(
        title = "Job run ID",
        description = "The ID of an existing EMR Serverless Spark job in this workspace, for example `{{ outputs.submit.jobRunId }}`."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> jobRunId;

    @Schema(
        title = "Wait for the Spark UI",
        description = "Maximum time to poll for `webUI`. Defaults to `PT0S` for a single lookup. A positive duration requires `includeWebUI` to be enabled (the default). Returns the last known state if the job finishes or the wait expires."
    )
    @PluginProperty(group = "execution")
    private Property<Duration> waitForWebUI;

    @Override
    public JobResult run(RunContext runContext) throws Exception {
        var api = connect(runContext);
        api.attach(jobId(runContext, this.jobRunId));
        var rWaitForWebUI = runContext.render(this.waitForWebUI).as(Duration.class).orElse(Duration.ZERO);
        var links = linkOptions(runContext);
        if (rWaitForWebUI.isNegative()) {
            throw new IllegalArgumentException("waitForWebUI must be nonnegative");
        }
        if (!links.webUI() && !rWaitForWebUI.isZero()) {
            throw new IllegalArgumentException("A positive waitForWebUI requires includeWebUI: true");
        }

        long start = System.nanoTime();
        while (true) {
            var job = api.describe(links);
            var left = rWaitForWebUI.minusNanos(System.nanoTime() - start);
            if (job.webUI() != null || job.finished() || "CancelFailed".equals(job.state())
                || left.isZero() || left.isNegative()) {
                return job;
            }
            Thread.sleep(left.compareTo(Duration.ofSeconds(3)) > 0 ? Duration.ofSeconds(3) : left);
        }
    }
}
