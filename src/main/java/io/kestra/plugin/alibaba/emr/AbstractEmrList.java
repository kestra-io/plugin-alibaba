package io.kestra.plugin.alibaba.emr;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.io.BufferedOutputStream;
import java.net.URI;
import java.nio.file.Files;
import java.util.List;

@SuperBuilder
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractEmrList extends EmrTask {
    @Schema(title = "Page size", description = "Maximum results in one EMR response. Defaults to 20, range 1–100.",
        minimum = "1", maximum = "100")
    @PluginProperty(group = "processing")
    @Builder.Default
    private Property<Integer> maxResults = Property.ofValue(20);

    @Schema(title = "Page token", description = "Pass nextToken from the previous page. Omit for the first page.")
    @PluginProperty(group = "processing")
    private Property<String> nextToken;

    @Schema(
        title = "Fetch type",
        description = "FETCH returns the current page by default. FETCH_ONE requests one row. STORE writes a page as an ION file. NONE returns page metadata only."
    )
    @PluginProperty(group = "processing")
    @NotNull
    @Builder.Default
    private Property<FetchType> fetchType = Property.ofValue(FetchType.FETCH);

    protected Paging paging(RunContext runContext) throws IllegalVariableEvaluationException {
        var rSize = runContext.render(maxResults).as(Integer.class).orElse(20);
        if (rSize < 1 || rSize > 100) {
            throw new IllegalArgumentException("Set maxResults between 1 and 100");
        }
        var rFetchType = runContext.render(fetchType).as(FetchType.class).orElse(FetchType.FETCH);
        return new Paging(rFetchType == FetchType.FETCH_ONE ? 1 : rSize, value(runContext, nextToken), rFetchType);
    }

    protected record Paging(int size, String token, FetchType mode) {
        <T> Page<T> output(RunContext runContext, List<T> rows) throws Exception {
            return switch (mode) {
                case FETCH -> new Page<>(rows, null, null);
                case FETCH_ONE -> new Page<>(null, rows.isEmpty() ? null : rows.getFirst(), null);
                case NONE -> new Page<>(null, null, null);
                case STORE -> {
                    var path = runContext.workingDir().createTempFile(".ion");
                    try {
                        try (var stream = new BufferedOutputStream(Files.newOutputStream(path))) {
                            for (T row : rows) {
                                FileSerde.write(stream, row);
                            }
                        }
                        yield new Page<>(null, null, runContext.storage().putFile(path.toFile()));
                    } finally {
                        Files.deleteIfExists(path);
                    }
                }
            };
        }
    }

    protected record Page<T>(List<T> rows, T row, URI uri) {
    }
}
