package io.kestra.plugin.alibaba.emr;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import com.aliyun.emr_serverless_spark20230808.Client;
import com.aliyun.emr_serverless_spark20230808.models.GetTemplateRequest;
import com.aliyun.emr_serverless_spark20230808.models.ListTemplateRequest;
import com.aliyun.emr_serverless_spark20230808.models.ListWorkspaceQueuesRequest;
import com.aliyun.emr_serverless_spark20230808.models.Template;

/** Workspace defaults read before submission. No settings are shared across task runs. */
final class TemplateResolver {
    static final class SelectionException extends IllegalArgumentException {
        SelectionException(String message) { super(message); }
    }
    private final Client client;
    private final String region;
    private final String workspace;

    TemplateResolver(Client client, String region, String workspace) {
        this.client = client;
        this.region = region;
        this.workspace = workspace;
    }

    record Resolved(String bizId, String name, String displayReleaseVersion, Boolean fusion,
                    Map<String, String> sparkConf) {
        static final Resolved EMPTY = new Resolved(null, null, null, null, Map.of());
    }

    Resolved resolve(boolean enableTemplate, String templateBizId, String templateName) throws Exception {
        String id = nonBlank(templateBizId);
        String name = nonBlank(templateName);
        if (id != null && name != null) {
            throw new SelectionException("Specify either templateBizId or templateName");
        }
        if (name != null) return settings(findByName(name));
        if (id == null && !enableTemplate) return Resolved.EMPTY;

        // Omitting templateBizId tells EMR to look up this workspace's default.
        var request = new GetTemplateRequest().setRegionId(region).setTemplateBizId(id);
        var body = client.getTemplate(workspace, request).getBody();
        if (body == null || Boolean.FALSE.equals(body.getSuccess())) {
            throw new IllegalStateException("GetTemplate did not return a successful response");
        }
        Template template = body.getData();
        String returnedId = template == null ? null : nonBlank(template.getBizId());
        if (id != null && !id.equals(returnedId)) {
            throw new SelectionException("GetTemplate did not return the requested templateBizId");
        }
        return returnedId == null ? Resolved.EMPTY : settings(template);
    }

    private Template findByName(String name) throws Exception {
        var body = client.listTemplate(workspace, new ListTemplateRequest().setRegionId(region)).getBody();
        if (body == null || Boolean.FALSE.equals(body.getSuccess())) {
            throw new IllegalStateException("ListTemplate did not return a successful response");
        }
        Template found = null;
        if (body.getData() != null) {
            for (var item : body.getData()) {
                if (item == null || !name.equals(item.getName())) continue;
                if (found != null) {
                    throw new SelectionException("Ambiguous templateName. Specify templateBizId instead");
                }
                found = item;
            }
        }
        if (found == null) throw new SelectionException("No workspace template matches templateName");
        return found;
    }

    private static Resolved settings(Template template) {
        var conf = new LinkedHashMap<String, String>();
        if (template.getSparkConf() != null) {
            for (var item : template.getSparkConf()) {
                if (item == null || item.getValue() == null) continue;
                String key = nonBlank(item.getKey());
                if (key != null) conf.put(key, item.getValue());
            }
        }
        // A template can contain both resource fields and duplicate Spark properties.
        resources(conf, "spark.driver.", template.getSparkDriverCores(), template.getSparkDriverMemory());
        resources(conf, "spark.executor.", template.getSparkExecutorCores(), template.getSparkExecutorMemory());
        return new Resolved(nonBlank(template.getBizId()), template.getName(),
            nonBlank(template.getDisplaySparkVersion()), template.getFusion(), Collections.unmodifiableMap(conf));
    }

    private static void resources(Map<String, String> conf, String prefix, Integer cores, Long bytes) {
        if (cores != null && cores > 0) conf.put(prefix + "cores", cores.toString());
        if (bytes != null && bytes > 0) {
            // EMR reports bytes. Preserve fractional GiB instead of truncating to whole GiB.
            long mib = Math.ceilDiv(bytes, 1024L * 1024);
            conf.put(prefix + "memory", mib % 1024 == 0 ? mib / 1024 + "g" : mib + "m");
        }
    }

    String resolveQueue(String resourceQueueId) throws Exception {
        String queue = nonBlank(resourceQueueId);
        if (queue != null) return queue;
        var request = new ListWorkspaceQueuesRequest().setRegionId(region).setEnvironment("dev");
        var body = client.listWorkspaceQueues(workspace, request).getBody();
        if (body == null) throw new IllegalStateException("ListWorkspaceQueues returned no response body");
        if (body.getQueues() != null) {
            for (var item : body.getQueues()) {
                if (item == null) continue;
                String name = nonBlank(item.getQueueName());
                if (name != null) return name;
            }
        }
        return "dev_queue";
    }

    private static String nonBlank(String value) {
        return value == null || value.isBlank() ? null : value.strip();
    }
}
