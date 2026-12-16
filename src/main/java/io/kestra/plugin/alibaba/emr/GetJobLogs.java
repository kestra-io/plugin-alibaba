package io.kestra.plugin.alibaba.emr;

import com.aliyun.emr_serverless_spark20230808.models.ListExecutorLogsRequest;
import com.aliyun.emr_serverless_spark20230808.models.ListExecutorLogsResponseBody;
import com.aliyun.emr_serverless_spark20230808.models.ListLogContentsRequest;
import com.aliyun.emr_serverless_spark20230808.models.ListLogContentsResponseBody.ListLogContentsResponseBodyListLogContent;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

@SuperBuilder
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Download a Spark driver or executor log",
    description = "Save a UTF-8 snapshot of one log stream in Kestra internal storage. Files are read in EMR API order. Retry if EMR has not published the stream yet. The snapshot may contain sensitive data."
)
@Plugin(
    examples = {
        @Example(
            title = "Download up to 1 MiB of driver standard error",
            full = true,
            code = """
                id: emr_get_job_logs
                namespace: company.team

                tasks:
                  - id: get_job_logs
                    type: io.kestra.plugin.alibaba.emr.GetJobLogs
                    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
                    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
                    region: cn-hangzhou
                    workspaceId: w-example
                    jobRunId: jr-example
                    executorId: driver
                    logType: stderr
                    maxBytes: 1048576
                """
        )
    }
)
public class GetJobLogs extends EmrTask implements RunnableTask<GetJobLogs.Output> {
    private static final int MIB = 1024 * 1024;

    @Schema(
        title = "Job run ID",
        description = "The ID of an existing EMR Serverless Spark job in this workspace, for example `{{ outputs.submit.jobRunId }}`."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> jobRunId;

    @Schema(
        title = "Driver or executor ID",
        description = "Defaults to `driver`. To read an executor log, use an ID from `ListJobExecutors`."
    )
    @PluginProperty(group = "source")
    @Builder.Default
    private Property<String> executorId = Property.ofValue("driver");

    @Schema(
        title = "Log stream",
        description = "Defaults to `stdout`. Use `log4j` or its alias `syslog` for the Spark system log.",
        allowableValues = {"stdout", "stderr", "log4j", "syslog", "startup"}
    )
    @PluginProperty(group = "source")
    @Builder.Default
    private Property<String> logType = Property.ofValue("stdout");

    @Schema(
        title = "Maximum snapshot size in bytes",
        description = "Limit the combined UTF-8 output to 1–16777216 bytes. Defaults to 1048576 bytes (1 MiB)."
    )
    @PluginProperty(group = "processing")
    @Builder.Default
    private Property<Integer> maxBytes = Property.ofValue(MIB);

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rJobRunId = jobId(runContext, this.jobRunId);
        var rExecutorId = runContext.render(this.executorId).as(String.class).orElse("driver");
        var rLogType = normalize(runContext.render(this.logType).as(String.class).orElse("stdout"));
        var rMaxBytes = runContext.render(this.maxBytes).as(Integer.class).orElse(MIB);
        return save(runContext, connect(runContext), rJobRunId, rExecutorId, rLogType, rMaxBytes);
    }

    static String normalize(String raw) {
        String stream = raw.toLowerCase(Locale.ROOT);
        if ("syslog".equals(stream)) {
            return "log4j";
        }
        if (!Set.of("stdout", "stderr", "log4j", "startup").contains(stream)) {
            throw new IllegalArgumentException("logType must be stdout, stderr, log4j (syslog) or startup");
        }
        return stream;
    }

    static final class NotPublished extends IOException {
        NotPublished() {
            super("No matching Spark log files available yet");
        }
    }

    static Output save(RunContext runContext, SparkApi api, String id, String executor, String stream, int limit)
        throws Exception {
        if (executor == null || !executor.matches("[A-Za-z0-9_-]{1,128}")) {
            throw new IllegalArgumentException("Invalid executorId");
        }
        var file = runContext.workingDir().createTempFile(".log");
        try {
            Snapshot snapshot;
            try (var out = Files.newOutputStream(file)) {
                snapshot = download(new EmrLogs(api, id, executor, stream), limit, out);
            }
            var uri = runContext.storage().putFile(file.toFile(), executor + "-" + stream + ".log");
            return new Output(uri, snapshot.bytes(), snapshot.truncated(), id, executor, stream);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    interface Logs {
        ListExecutorLogsResponseBody list(String token) throws Exception;
        ListLogContentsResponseBodyListLogContent read(String file, int offset, int length) throws Exception;
    }

    private record EmrLogs(SparkApi api, String id, String executor, String stream) implements Logs {
        @Override
        public ListExecutorLogsResponseBody list(String token) throws Exception {
            var request = new ListExecutorLogsRequest().setRegionId(api.region()).setLogType(stream)
                .setMaxResults(100).setNextToken(token);
            return api.call("ListExecutorLogs", () ->
                api.client().listExecutorLogs(api.workspace(), id, executor, request).getBody());
        }

        @Override
        public ListLogContentsResponseBodyListLogContent read(String file, int offset, int length) throws Exception {
            var request = new ListLogContentsRequest().setRegionId(api.region()).setFileName(file)
                .setOffset(offset).setLength(length);
            var body = api.call("ListLogContents", () ->
                api.client().listLogContents(api.workspace(), request).getBody());
            return body.getListLogContent();
        }
    }

    record Snapshot(int bytes, boolean truncated) {}

    static Snapshot download(Logs logs, int limit, OutputStream out) throws Exception {
        if (limit < 1 || limit > 16 * MIB) {
            throw new IllegalArgumentException("maxBytes must be between 1 and 16777216");
        }
        int written = 0;
        String token = null;
        var tokens = new HashSet<String>();
        var files = new HashSet<String>();
        do {
            if (!tokens.add(token) || tokens.size() > 100) {
                throw new IOException("Invalid or excessive ListExecutorLogs pagination");
            }
            var page = logs.list(token);
            if (page == null) {
                throw new IOException("No ListExecutorLogs response");
            }
            token = page.getNextToken();
            if (page.getLogs() == null) {
                continue;
            }
            for (var file : page.getLogs()) {
                if (file == null || file.getFileName() == null || file.getFileName().isBlank()) {
                    throw new IOException("Invalid log file metadata");
                }
                if (!files.add(file.getFileName()) || Long.valueOf(0).equals(file.getFileSize())) {
                    continue;
                }
                int offset = 0;
                long total = file.getFileSize() == null ? -1L : file.getFileSize();
                do {
                    if (written == limit) {
                        return new Snapshot(written, true);
                    }
                    // EMR decodes each byte range separately. Read a few bytes ahead so a
                    // split UTF-8 character can be read intact in the next request.
                    int remaining = limit - written;
                    int budget = Math.min(MIB - 4, remaining);
                    var chunk = logs.read(file.getFileName(), offset, budget + 4);
                    if (chunk == null) {
                        throw new IOException("Log data is not available yet");
                    }
                    if (chunk.getTotalLength() != null) {
                        total = chunk.getTotalLength();
                    }
                    Snapshot part = copyPrefix(chunk, budget, out);
                    written += part.bytes();
                    offset += part.bytes();
                    if (part.truncated() && budget == remaining) {
                        return new Snapshot(written, true);
                    }
                    if (part.bytes() == 0) {
                        if (total > offset) {
                            throw new IOException("No progress reading Spark logs");
                        }
                        break;
                    }
                    if (!part.truncated() && (total < 0 || offset >= total)) {
                        break;
                    }
                } while (true);
            }
        } while (token != null && !token.isBlank());
        if (files.isEmpty()) {
            throw new NotPublished();
        }
        return new Snapshot(written, false);
    }

    private static Snapshot copyPrefix(ListLogContentsResponseBodyListLogContent chunk, int budget, OutputStream out)
        throws IOException {
        int used = 0;
        if (chunk.getContents() == null) {
            return new Snapshot(0, false);
        }
        for (var line : chunk.getContents()) {
            if (line == null || line.getLineContent() == null) {
                continue;
            }
            byte[] bytes = line.getLineContent().getBytes(StandardCharsets.UTF_8);
            int n = Math.min(budget - used, bytes.length);
            while (n > 0 && n < bytes.length && (bytes[n] & 0xc0) == 0x80) {
                n--;
            }
            out.write(bytes, 0, n);
            used += n;
            if (n < bytes.length) {
                return new Snapshot(used, true);
            }
        }
        return new Snapshot(used, false);
    }

    public record Output(
        @Schema(title = "Log snapshot URI in Kestra internal storage") URI uri,
        @Schema(title = "UTF-8 bytes saved") int bytes,
        @Schema(title = "Whether the snapshot reached the byte limit before the stream ended") boolean truncated,
        @Schema(title = "Spark job run ID") String jobRunId,
        @Schema(title = "Driver or executor ID") String executorId,
        @Schema(title = "Log stream after resolving aliases") String logType
    ) implements io.kestra.core.models.tasks.Output {}
}
