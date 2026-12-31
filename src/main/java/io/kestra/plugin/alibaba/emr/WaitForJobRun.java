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

@SuperBuilder
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Wait for an EMR Serverless Spark job",
    description = """
        Poll an existing job until it finishes. The task fails if the job fails or is cancelled.
        By default, stopping the wait leaves the remote job running. Set `cancelOnKill: true` to request cancellation when the task is killed or times out.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Monitor a Spark job every 15 seconds",
            full = true,
            code = """
                id: emr_wait_for_job_run
                namespace: company.team

                tasks:
                  - id: submit
                    type: io.kestra.plugin.alibaba.emr.SubmitJobRun
                    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
                    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
                    region: cn-hangzhou
                    workspaceId: w-example
                    resourceQueueId: batch
                    sql: "SELECT 1"
                    sparkConf:
                      spark.driver.cores: "1"
                      spark.driver.memory: "4g"
                      spark.executor.cores: "1"
                      spark.executor.memory: "4g"
                    waitForCompletion: false

                  - id: wait_for_job_run
                    type: io.kestra.plugin.alibaba.emr.WaitForJobRun
                    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
                    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
                    region: cn-hangzhou
                    workspaceId: w-example
                    jobRunId: "{{ outputs.submit.jobRunId }}"
                    pollInterval: PT15S
                    cancelOnKill: false
                    timeout: PT30M
                """
        )
    }
)
public class WaitForJobRun extends AbstractEmr {
    @Schema(
        title = "Job run ID",
        description = """
            The ID of an existing EMR Serverless Spark job in this workspace, for example `{{ outputs.submit.jobRunId }}`.
            """
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> jobRunId;

    @Override
    protected Output execute(RunContext runContext, SparkJob job) throws Exception {
        job.attach(required(runContext, jobRunId, "jobRunId"));
        return job.awaitCompletion();
    }

    @Override
    protected boolean ownsJob() {
        return false;
    }
}
