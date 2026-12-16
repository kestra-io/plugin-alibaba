package io.kestra.plugin.alibaba.emr;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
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

@SuperBuilder
@Getter
@NoArgsConstructor
@EqualsAndHashCode
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
public abstract class JobRunTask extends EmrTask implements RunnableTask<JobResult> {
    @Schema(
        title = "Include Spark UI link",
        description = "Include the temporary Spark UI or History Server link in `webUI` when EMR returns it. Defaults to true. Set to false if execution viewers should not receive the access token."
    )
    @PluginProperty(group = "advanced")
    private Property<Boolean> includeWebUI;

    @Schema(
        title = "Include signed driver log links",
        description = "Include temporary URLs for live driver logs in the outputs. Defaults to false. Unsigned OSS paths and console links remain available. Restrict access to execution outputs when enabled."
    )
    @PluginProperty(group = "advanced")
    private Property<Boolean> includeSignedLogUrls;

    @Schema(
        title = "Include signed URLs",
        description = "Legacy setting for both temporary link types. Explicit `includeWebUI` and `includeSignedLogUrls` settings take precedence independently.",
        deprecated = true
    )
    @PluginProperty(group = "advanced")
    private Property<Boolean> includeSignedUrls;

    final SparkApi.LinkOptions linkOptions(RunContext runContext) throws IllegalVariableEvaluationException {
        var rWebUI = runContext.render(includeWebUI).as(Boolean.class);
        var rLogs = runContext.render(includeSignedLogUrls).as(Boolean.class);
        if (rWebUI.isPresent() && rLogs.isPresent()) {
            return new SparkApi.LinkOptions(rWebUI.get(), rLogs.get());
        }
        var rLegacy = runContext.render(includeSignedUrls).as(Boolean.class);
        return new SparkApi.LinkOptions(rWebUI.orElse(rLegacy.orElse(true)), rLogs.orElse(rLegacy.orElse(false)));
    }
}
