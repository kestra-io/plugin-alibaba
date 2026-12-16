package io.kestra.plugin.alibaba.emr;

import com.aliyun.emr_serverless_spark20230808.models.ListJobExecutorsRequest;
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
import java.util.List;

@SuperBuilder
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "List Spark drivers and executors",
    description = "Returns a page of executor metrics and IDs for log collection. Archived jobs may lack status and metrics."
)
@Plugin(
    examples = @Example(
        title = "Find executor IDs for a Spark job",
        full = true,
        code = """
            id: list_spark_executors
            namespace: company.team
            tasks:
              - id: list
                type: io.kestra.plugin.alibaba.emr.ListJobExecutors
                region: cn-hangzhou
                accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
                accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
                workspaceId: w-example
                jobRunId: jr-example
                maxResults: 10
            """
    )
)
public class ListJobExecutors extends AbstractEmrList implements RunnableTask<ListJobExecutors.Output> {
    @NotNull
    @Schema(title = "Job run ID", description = "ID returned by SubmitJobRun.")
    @PluginProperty(group = "main")
    private Property<String> jobRunId;

    @Schema(title = "Executor type", description = "Filter by driver or executor. Defaults to both.",
        allowableValues = {"driver", "executor"})
    @PluginProperty(group = "processing")
    private Property<String> executorType;

    @Schema(title = "Status", description = "Exclude unknown statuses when filtering archived jobs.",
        allowableValues = {"Active", "Dead"})
    @PluginProperty(group = "processing")
    private Property<String> status;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rId = jobId(runContext, jobRunId);
        var rType = value(runContext, executorType);
        var rState = value(runContext, status);
        if (rType != null && !"driver".equalsIgnoreCase(rType) && !"executor".equalsIgnoreCase(rType)) {
            throw new IllegalArgumentException("executorType must be driver or executor");
        }
        if (rState != null && !"Active".equalsIgnoreCase(rState) && !"Dead".equalsIgnoreCase(rState)) {
            throw new IllegalArgumentException("status must be Active or Dead");
        }
        var paging = paging(runContext);
        var result = page(connect(runContext), rId, rType, rState, paging.size(), paging.token());
        var page = paging.output(runContext, result.executors());
        return new Output(rId, page.rows() == null ? null : result.executorIds(), page.rows(), page.row(), page.uri(),
            result.executors().size(), result.nextToken(), result.totalCount(), result.requestId());
    }

    static Result page(SparkApi api, String id, String type, String state, int size, String token)
            throws InterruptedException {
        var request = new ListJobExecutorsRequest().setRegionId(api.region()).setExecutorType(type)
            .setStatus(state).setMaxResults(size).setNextToken(token);
        var body = api.call("ListJobExecutors", () ->
            api.client().listJobExecutors(api.workspace(), id, request).getBody());
        // The SDK spells the response key "exexutors". The OSS fallback may omit status and ignore its filter.
        List<Item> executors = body.getExexutors() == null ? List.of() : body.getExexutors().stream()
            .filter(e -> state == null || state.equalsIgnoreCase(e.getStatus()))
            .map(e -> new Item(e.getExecutorId(), e.getExecutorType(), e.getStatus(), e.getAddTime(),
                e.getTotalCores(), e.getMaxMemory(), e.getMemoryUsed(), e.getDiskUsed(), e.getActiveTasks(),
                e.getCompletedTasks(), e.getFailedTasks(), e.getTotalTasks(), e.getTotalDuration(), e.getTotalGCTime()))
            .toList();
        List<String> ids = executors.stream().filter(e -> !"driver".equalsIgnoreCase(e.executorType()))
            .map(Item::executorId).filter(i -> i != null && !i.isBlank() && !"driver".equalsIgnoreCase(i))
            .distinct().toList();
        return new Result(ids, executors, body.getNextToken(), body.getTotalCount(), body.getRequestId());
    }

    record Result(List<String> executorIds, List<Item> executors, String nextToken, Integer totalCount, String requestId) {
    }

    public record Item(
        @Schema(title = "Executor ID") String executorId,
        @Schema(title = "Executor type") String executorType,
        @Schema(title = "Executor status") String status,
        @Schema(title = "Registration time in epoch milliseconds") Long addTime,
        @Schema(title = "Total CPU cores") Long totalCores,
        @Schema(title = "Maximum memory in bytes") Long maxMemory,
        @Schema(title = "Used memory in bytes") Long memoryUsed,
        @Schema(title = "Used disk space in bytes") Long diskUsed,
        @Schema(title = "Active tasks") Long activeTasks,
        @Schema(title = "Completed tasks") Long completedTasks,
        @Schema(title = "Failed tasks") Long failedTasks,
        @Schema(title = "Total tasks") Long totalTasks,
        @Schema(title = "Total task duration in milliseconds") Long totalDuration,
        @Schema(title = "Garbage collection time in milliseconds") Long totalGCTime
    ) {
    }

    public record Output(
        @Schema(title = "Spark job run ID") String jobRunId,
        @Schema(title = "Distinct executor IDs for FETCH, excluding the driver") List<String> executorIds,
        @Schema(title = "Driver and executor summaries for FETCH") List<Item> executors,
        @Schema(title = "Summary for FETCH_ONE") Item row,
        @Schema(title = "ION file for STORE") URI uri,
        @Schema(title = "Number of matching entries in this page") int size,
        @Schema(title = "Token for the next page") String nextToken,
        @Schema(title = "Total reported by EMR before local status filtering") Integer totalCount,
        @Schema(title = "EMR request ID") String requestId
    ) implements io.kestra.core.models.tasks.Output {
    }
}
