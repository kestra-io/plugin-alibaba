package io.kestra.plugin.alibaba.emr;

import com.aliyun.emr_serverless_spark20230808.models.ListJobRunsRequest;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.net.URI;
import java.util.List;
import java.util.Map;

@SuperBuilder
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "List EMR Serverless Spark jobs",
    description = "Returns one page of job summaries without SQL or Spark configuration. Pass nextToken to retrieve another page."
)
@Plugin(
    examples = @Example(
        title = "List successful Spark jobs in a workspace",
        full = true,
        code = """
            id: list_spark_jobs
            namespace: company.team
            tasks:
              - id: list
                type: io.kestra.plugin.alibaba.emr.ListJobRuns
                region: cn-hangzhou
                accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
                accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
                workspaceId: w-example
                states: [Success]
                maxResults: 10
            """
    )
)
public class ListJobRuns extends AbstractEmrList implements RunnableTask<ListJobRuns.Output> {
    @Schema(title = "Job name", description = "Filter jobs by name.")
    @PluginProperty(group = "processing")
    private Property<String> name;

    @Schema(title = "Queue", description = "Filter jobs by resource queue name.")
    @PluginProperty(group = "processing")
    private Property<String> resourceQueueId;

    @Schema(title = "Job states", description = "Only include jobs in these states, such as Running or Success.")
    @PluginProperty(group = "processing")
    private Property<List<String>> states;

    @Schema(title = "Job tags", description = "Filter jobs by tag keys and values.")
    @PluginProperty(group = "processing")
    private Property<Map<String, String>> tags;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var api = connect(runContext);
        var paging = paging(runContext);
        var request = new ListJobRunsRequest()
            .setRegionId(api.region())
            .setName(value(runContext, name))
            .setResourceQueueId(value(runContext, resourceQueueId))
            .setNextToken(paging.token())
            .setMaxResults(paging.size());
        var rStates = runContext.render(states).asList(String.class);
        if (!rStates.isEmpty()) {
            request.setStates(rStates);
        }
        var rTags = runContext.render(tags).asMap(String.class, String.class);
        if (!rTags.isEmpty()) {
            request.setTags(rTags.entrySet().stream().map(e ->
                new ListJobRunsRequest.ListJobRunsRequestTags().setKey(e.getKey()).setValue(e.getValue())).toList());
        }
        var body = api.call("ListJobRuns", () -> api.client().listJobRuns(api.workspace(), request).getBody());
        List<Item> jobs = body.getJobRuns() == null ? List.of() : body.getJobRuns().stream().map(j ->
            new Item(j.getJobRunId(), j.getName(), j.getCodeType(), j.getState(), j.getResourceQueueId(),
                j.getSubmitTime(), j.getEndTime(), j.getCuHours())).toList();
        var page = paging.output(runContext, jobs);
        return new Output(page.rows(), page.row(), page.uri(), jobs.size(), body.getNextToken(),
            body.getTotalCount(), body.getRequestId());
    }

    public record Item(
        @Schema(title = "Job run ID") String jobRunId,
        @Schema(title = "Job name") String name,
        @Schema(title = "Code type") String codeType,
        @Schema(title = "Job state") String state,
        @Schema(title = "Resource queue") String resourceQueueId,
        @Schema(title = "Submission time in epoch milliseconds") Long submitTime,
        @Schema(title = "End time in epoch milliseconds") Long endTime,
        @Schema(title = "Compute unit hours") Double cuHours
    ) {
    }

    public record Output(
        @Schema(title = "Job summaries for FETCH") List<Item> jobRuns,
        @Schema(title = "Job summary for FETCH_ONE") Item row,
        @Schema(title = "ION file for STORE") URI uri,
        @Schema(title = "Number of jobs in the page") int size,
        @Schema(title = "Token for the next page") String nextToken,
        @Schema(title = "Total reported by EMR") Integer totalCount,
        @Schema(title = "EMR request ID") String requestId
    ) implements io.kestra.core.models.tasks.Output {
    }
}
