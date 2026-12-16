package io.kestra.plugin.alibaba.emr;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Cancel an EMR Serverless Spark job",
    description = "Request cancellation unless the job has already finished or is being cancelled. A state of `Cancelling` means the request is still in progress. Use `GetJobRun` to confirm the final state."
)
@Plugin(
    examples = {
        @Example(
            title = "Cancel an existing Spark job",
            full = true,
            code = """
                id: emr_cancel_job_run
                namespace: company.team

                tasks:
                  - id: cancel_job_run
                    type: io.kestra.plugin.alibaba.emr.CancelJobRun
                    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
                    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
                    region: cn-hangzhou
                    workspaceId: w-example
                    jobRunId: jr-example
                """
        )
    }
)
public class CancelJobRun extends EmrTask implements RunnableTask<CancelJobRun.Output> {
    @Schema(
        title = "Job run ID",
        description = "The ID of an existing EMR Serverless Spark job in this workspace, for example `{{ outputs.submit.jobRunId }}`."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> jobRunId;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var api = connect(runContext);
        var rJobRunId = jobId(runContext, this.jobRunId);
        api.attach(rJobRunId);
        var job = api.describe(SparkApi.LinkOptions.NONE);
        if (job.finished() || "Cancelling".equals(job.state())) {
            return new Output(rJobRunId, job.state(), false, job.requestId());
        }

        var requestId = api.requestCancel();
        var current = api.describe(SparkApi.LinkOptions.NONE);
        var output = new Output(rJobRunId, current.state(), true, requestId);
        if ("CancelFailed".equals(current.state())) {
            throw new RunnableTaskException("EMR failed to cancel " + rJobRunId, output);
        }
        return output;
    }

    public record Output(
        @Schema(title = "Spark job run ID") String jobRunId,
        @Schema(title = "Job state at the latest status check") String state,
        @Schema(title = "Whether this task sent a cancellation request") boolean requested,
        @Schema(title = "Cancellation request ID, or lookup request ID if cancellation was skipped") String requestId
    ) implements io.kestra.core.models.tasks.Output {}
}
