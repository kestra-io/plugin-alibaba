package io.kestra.plugin.alibaba.emr;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

@SuperBuilder
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Collect Spark driver and executor logs",
    description = "Save each nonempty log stream as a file in Kestra internal storage. Use the `files` output to preview or download each snapshot. Logs may contain sensitive data. Restrict access to the execution and its stored files."
)
@Plugin(
    examples = {
        @Example(
            title = "Collect driver logs and logs from up to two executors",
            full = true,
            code = """
                id: emr_collect_job_logs
                namespace: company.team

                tasks:
                  - id: collect_job_logs
                    type: io.kestra.plugin.alibaba.emr.CollectJobLogs
                    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
                    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
                    region: cn-hangzhou
                    workspaceId: w-example
                    jobRunId: jr-example
                    maxExecutors: 2
                    logTypes: [stdout, stderr, log4j, startup]
                    maxBytes: 1048576
                """
        )
    }
)
public class CollectJobLogs extends EmrTask implements RunnableTask<CollectJobLogs.Output> {
    @Schema(
        title = "Job run ID",
        description = "The ID of an existing EMR Serverless Spark job in this workspace, for example `{{ outputs.submit.jobRunId }}`."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> jobRunId;

    @Schema(
        title = "Include driver logs",
        description = "Defaults to `true`. Set to `false` and select one or more executors to collect only executor logs."
    )
    @PluginProperty(group = "source")
    private Property<Boolean> includeDriver;

    @Schema(
        title = "Executor IDs",
        description = "Select up to 20 executor IDs from `ListJobExecutors`. Leave `maxExecutors` at zero when specifying IDs."
    )
    @PluginProperty(group = "source")
    private Property<List<String>> executorIds;

    @Schema(
        title = "Maximum number of executors to select automatically",
        description = "Choose 0 to 20 executors from the first page returned by EMR. Defaults to 0. Leave `executorIds` empty to use automatic selection."
    )
    @PluginProperty(group = "source")
    private Property<Integer> maxExecutors;

    @Schema(
        title = "Log streams",
        description = "By default, collect `stdout`, `stderr`, `log4j` and `startup`. The alias `syslog` selects the `log4j` stream."
    )
    @PluginProperty(group = "source")
    private Property<List<String>> logTypes;

    @Schema(
        title = "Maximum bytes per stream",
        description = "Set a limit from 1 to 16777216 bytes per stream. Defaults to 1048576 bytes (1 MiB). The task saves at most 64 MiB across all streams."
    )
    @PluginProperty(group = "processing")
    private Property<Integer> maxBytes;

    @Schema(
        title = "Require at least one nonempty log",
        description = "Defaults to `false`. Set to `true` to fail if no nonempty file is available. Use a task retry policy to allow time for EMR to publish archived logs."
    )
    @PluginProperty(group = "reliability")
    private Property<Boolean> requireLogs;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rJobRunId = jobId(runContext, this.jobRunId);
        var rMaxExecutors = runContext.render(this.maxExecutors).as(Integer.class).orElse(0);
        var rMaxBytes = runContext.render(this.maxBytes).as(Integer.class).orElse(1024 * 1024);
        var rExecutorIds = runContext.render(this.executorIds).asList(String.class);
        if (rMaxExecutors < 0 || rMaxExecutors > 20 || rExecutorIds.size() > 20 || (rMaxExecutors > 0 && !rExecutorIds.isEmpty())) {
            throw new IllegalArgumentException("Choose up to 20 executorIds or set maxExecutors to 0–20");
        }
        if (rMaxBytes < 1 || rMaxBytes > 16 * 1024 * 1024) {
            throw new IllegalArgumentException("maxBytes must be between 1 and 16777216");
        }

        var rLogTypes = runContext.render(this.logTypes).asList(String.class);
        if (rLogTypes.isEmpty()) {
            rLogTypes = List.of("stdout", "stderr", "log4j", "startup");
        }
        var streams = rLogTypes.stream().map(GetJobLogs::normalize).distinct().toList();
        var targets = new LinkedHashSet<String>();
        var rIncludeDriver = runContext.render(this.includeDriver).as(Boolean.class).orElse(true);
        if (rIncludeDriver) {
            targets.add("driver");
        }
        var api = connect(runContext);
        if (rMaxExecutors > 0) {
            var page = ListJobExecutors.page(api, rJobRunId, "executor", null, rMaxExecutors + 1, null);
            targets.addAll(page.executorIds().stream().limit(rMaxExecutors).toList());
        } else {
            targets.addAll(rExecutorIds);
        }

        var files = new LinkedHashMap<String, URI>();
        var missing = new ArrayList<String>();
        var empty = new ArrayList<String>();
        var truncated = new ArrayList<String>();
        var skipped = new ArrayList<String>();
        int bytes = 0;
        int capacity = 64 * 1024 * 1024;
        for (var executor : targets) {
            for (var stream : streams) {
                String key = executor + "-" + stream + ".log";
                if (bytes == capacity) {
                    skipped.add(key);
                    continue;
                }
                try {
                    var file = GetJobLogs.save(runContext, api, rJobRunId, executor, stream, Math.min(rMaxBytes, capacity - bytes));
                    bytes += file.bytes();
                    if (file.truncated()) {
                        truncated.add(key);
                    }
                    if (file.bytes() == 0) {
                        empty.add(key);
                    } else {
                        files.put(key, file.uri());
                    }
                } catch (GetJobLogs.NotPublished absent) {
                    missing.add(key);
                } catch (SparkApi.ApiFailure e) {
                    if (!e.missingFile()) {
                        throw e;
                    }
                    missing.add(key);
                }
            }
        }
        runContext.logger().info("Spark log files for {}: saved={}, empty={}, unavailable={}, truncated={}, skipped={}",
            rJobRunId, files.size(), empty.size(), missing.size(), truncated.size(), skipped.size());
        if (files.isEmpty() && runContext.render(this.requireLogs).as(Boolean.class).orElse(false)) {
            throw new GetJobLogs.NotPublished();
        }
        return new Output(rJobRunId, files, bytes, missing, empty, truncated, skipped);
    }

    public record Output(
        @Schema(title = "Spark job run ID") String jobRunId,
        @Schema(
            title = "Log files in Kestra internal storage",
            description = "Maps nonempty file names such as `driver-stdout.log` and `1-log4j.log` to their storage URIs."
        ) Map<String, URI> files,
        @Schema(title = "Total number of UTF-8 bytes saved") int bytes,
        @Schema(title = "Files that EMR has not published") List<String> missing,
        @Schema(title = "Files with zero bytes saved") List<String> empty,
        @Schema(title = "Files shortened by a byte limit") List<String> truncated,
        @Schema(title = "Files skipped after reaching the 64 MiB total limit") List<String> skipped
    ) implements io.kestra.core.models.tasks.Output {}
}
