package io.kestra.plugin.alibaba.emr;

import io.kestra.core.models.tasks.Output;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.Map;

@Schema(title = "EMR Serverless Spark job details")
public record JobResult(
    @Schema(title = "Alibaba Cloud region ID") String regionId,
    @Schema(title = "EMR Serverless Spark workspace ID") String workspaceId,
    @Schema(title = "Spark job run ID", description = "Available after submission. A dry run has no job run ID.") String jobRunId,
    @Schema(title = "Spark job name") String name,
    @Schema(title = "Job state", description = "A dry run returns `Preview`. An asynchronous submission returns `Submitted` before polling.") String state,
    @Schema(title = "Spark code type") String codeType,
    @Schema(title = "Resource queue ID") String resourceQueueId,
    @Schema(title = "Spark runtime release version") String releaseVersion,
    @Schema(title = "Display name of the Spark release") String displayReleaseVersion,
    @Schema(title = "Whether Fusion is enabled") Boolean fusion,
    @Schema(title = "Template ID resolved during submission") String templateBizId,
    @Schema(title = "Template name resolved during submission") String templateName,
    @Schema(title = "Driver, executor and dynamic allocation settings resolved during submission") Map<String, String> resources,
    @Schema(title = "EMR API request ID") String requestId,
    @Schema(
        title = "Temporary Spark UI or History Server URL",
        description = "Included by default when EMR provides a link. Set `includeWebUI: false` to omit it. Restrict access to this URL and use `GetJobRun` to refresh an expired link."
    ) String webUI,
    @Schema(title = "Job details in the Alibaba Cloud console") String consoleUrl,
    @Schema(title = "Driver logs in the Alibaba Cloud console") String driverLogsUrl,
    @Schema(title = "Executor logs in the Alibaba Cloud console") String executorLogsUrl,
    @Schema(title = "Driver standard output URL or OSS path", description = "Live URLs require `includeSignedLogUrls: true`.") String driverStdout,
    @Schema(title = "Driver standard error URL or OSS path", description = "Live URLs require `includeSignedLogUrls: true`.") String driverStderr,
    @Schema(title = "Driver system log URL or OSS path", description = "Live URLs require `includeSignedLogUrls: true`.") String driverSyslog,
    @Schema(title = "Driver startup log URL or OSS path", description = "Live URLs require `includeSignedLogUrls: true`.") String driverStartup,
    @Schema(title = "Submission time in milliseconds since the Unix epoch") Long submitTime,
    @Schema(title = "Completion time in milliseconds since the Unix epoch") Long endTime,
    @Schema(title = "State change reason code reported by EMR") String errorCode
) implements Output {
    boolean finished() {
        return switch (state) {
            case "Success", "Failed", "Cancelled" -> true;
            default -> false;
        };
    }

    @Override
    public String toString() {
        // The generated record representation would include temporary access tokens.
        return "JobResult[jobRunId=" + jobRunId + ", state=" + state + "]";
    }
}
