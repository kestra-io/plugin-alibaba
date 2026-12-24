package io.kestra.plugin.alibaba.emr;

import io.kestra.core.models.tasks.Output;
import io.swagger.v3.oas.annotations.media.Schema;

@Schema(title = "EMR Serverless Spark job run")
public record JobResult(
    @Schema(title = "Alibaba Cloud region ID") String regionId,
    @Schema(title = "Workspace ID") String workspaceId,
    @Schema(title = "Spark job run ID", description = "Pass this value to WaitForJobRun to monitor an asynchronous submission.") String jobRunId,
    @Schema(title = "Job state", description = "An asynchronous submission returns Submitted. A completed job returns its EMR state.") String state,
    @Schema(title = "State change reason code reported by EMR") String errorCode
) implements Output {
}
