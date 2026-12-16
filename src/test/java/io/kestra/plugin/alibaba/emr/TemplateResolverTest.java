package io.kestra.plugin.alibaba.emr;

import java.util.List;
import java.util.Map;

import com.aliyun.emr_serverless_spark20230808.Client;
import com.aliyun.emr_serverless_spark20230808.models.GetTemplateRequest;
import com.aliyun.emr_serverless_spark20230808.models.GetTemplateResponse;
import com.aliyun.emr_serverless_spark20230808.models.GetTemplateResponseBody;
import com.aliyun.emr_serverless_spark20230808.models.ListTemplateRequest;
import com.aliyun.emr_serverless_spark20230808.models.ListTemplateResponse;
import com.aliyun.emr_serverless_spark20230808.models.ListTemplateResponseBody;
import com.aliyun.emr_serverless_spark20230808.models.ListWorkspaceQueuesRequest;
import com.aliyun.emr_serverless_spark20230808.models.ListWorkspaceQueuesResponse;
import com.aliyun.emr_serverless_spark20230808.models.ListWorkspaceQueuesResponseBody;
import com.aliyun.emr_serverless_spark20230808.models.ListWorkspaceQueuesResponseBody.ListWorkspaceQueuesResponseBodyQueues;
import com.aliyun.emr_serverless_spark20230808.models.SparkConf;
import com.aliyun.emr_serverless_spark20230808.models.Template;
import com.aliyun.teaopenapi.models.Config;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TemplateResolverTest {
    private static final String REGION = "cn-hangzhou";
    private static final String WORKSPACE = "w-example";

    // Override all SDK methods under test. No running server or credentials required.
    private static final class StubClient extends Client {
        final GetTemplateResponseBody single = new GetTemplateResponseBody().setSuccess(true);
        final ListTemplateResponseBody listing = new ListTemplateResponseBody().setSuccess(true);
        final ListWorkspaceQueuesResponseBody queues = new ListWorkspaceQueuesResponseBody();
        GetTemplateRequest lookup;
        int calls;

        StubClient() throws Exception {
            super(new Config().setRegionId(REGION).setEndpoint("127.0.0.1")
                .setAccessKeyId("mock").setAccessKeySecret("mock"));
        }

        private void check(String workspace, String region) {
            assertEquals(WORKSPACE, workspace);
            assertEquals(REGION, region);
            calls++;
        }

        @Override
        public GetTemplateResponse getTemplate(String workspace, GetTemplateRequest request) {
            check(workspace, request.getRegionId());
            lookup = request;
            return new GetTemplateResponse().setBody(single);
        }

        @Override
        public ListTemplateResponse listTemplate(String workspace, ListTemplateRequest request) {
            check(workspace, request.getRegionId());
            return new ListTemplateResponse().setBody(listing);
        }

        @Override
        public ListWorkspaceQueuesResponse listWorkspaceQueues(String workspace, ListWorkspaceQueuesRequest request) {
            check(workspace, request.getRegionId());
            assertEquals("dev", request.getEnvironment());
            return new ListWorkspaceQueuesResponse().setBody(queues);
        }
    }

    private StubClient client;
    private TemplateResolver resolver;

    @BeforeEach void init() throws Exception {
        client = new StubClient();
        resolver = new TemplateResolver(client, REGION, WORKSPACE);
    }

    @Test void disabledTemplateAndExplicitQueueAvoidLookups() throws Exception {
        assertTrue(resolver.resolve(false, null, null).sparkConf().isEmpty());
        assertEquals("batch", resolver.resolveQueue("batch"));
        assertEquals(0, client.calls);
    }

    @Test void missingWorkspaceDefaultIsNormalButApiFailureIsNot() throws Exception {
        assertNull(resolver.resolve(true, null, null).bizId());
        client.single.setData(new Template().setSparkDriverCores(4));
        assertTrue(resolver.resolve(true, null, null).sparkConf().isEmpty());
        client.single.setSuccess(false);
        assertThrows(IllegalStateException.class, () -> resolver.resolve(true, null, null));
    }

    @Test void defaultExtractsResourcesAndKeepsFractionalGiB() throws Exception {
        client.single.setData(new Template().setBizId("t-def").setName("standard")
            .setDisplaySparkVersion("esr-4.1.1").setFusion(true)
            .setSparkDriverCores(2).setSparkExecutorCores(4)
            .setSparkDriverMemory(4L << 30).setSparkExecutorMemory(5632L << 20)
            .setSparkConf(List.of(
                new SparkConf().setKey("spark.driver.cores").setValue("8"),
                new SparkConf().setKey(" ").setValue("ignored"),
                new SparkConf().setKey("spark.sql.shuffle.partitions").setValue("100"),
                new SparkConf().setKey("spark.sql.shuffle.partitions").setValue("200"))));
        var result = resolver.resolve(true, null, null);
        assertNull(client.lookup.getTemplateBizId());
        assertEquals("t-def", result.bizId());
        assertEquals("standard", result.name());
        assertEquals("esr-4.1.1", result.displayReleaseVersion());
        assertTrue(result.fusion());
        assertEquals(Map.of("spark.driver.cores", "2", "spark.executor.cores", "4",
            "spark.driver.memory", "4g", "spark.executor.memory", "5632m",
            "spark.sql.shuffle.partitions", "200"), result.sparkConf());
    }

    @Test void explicitIdSkipsDefaultAndRejectsMismatchedResponse() throws Exception {
        client.single.setData(new Template().setBizId("t-alt").setFusion(false));
        assertFalse(resolver.resolve(false, "t-alt", null).fusion());
        assertEquals("t-alt", client.lookup.getTemplateBizId());
        assertThrows(IllegalArgumentException.class, () -> resolver.resolve(true, "t-other", null));
        assertThrows(IllegalArgumentException.class, () -> resolver.resolve(true, "t-alt", "both"));
    }

    @Test void namedTemplateWorksWithoutDefaultAndMustBeUnique() throws Exception {
        var target = new Template().setBizId("t-one").setName("etl");
        client.listing.setData(List.of(new Template().setName("other"), target));
        assertEquals("t-one", resolver.resolve(true, null, "etl").bizId());
        assertNull(client.lookup);
        assertThrows(IllegalArgumentException.class, () -> resolver.resolve(true, null, "missing"));
        client.listing.setData(List.of(target, new Template().setName("etl").setBizId("t-two")));
        assertThrows(IllegalArgumentException.class, () -> resolver.resolve(true, null, "etl"));
    }

    @Test void missingQueueUsesFirstDevelopmentQueueThenFallback() throws Exception {
        client.queues.setQueues(List.of(new ListWorkspaceQueuesResponseBodyQueues().setQueueName("custom"),
            new ListWorkspaceQueuesResponseBodyQueues().setQueueName("other")));
        assertEquals("custom", resolver.resolveQueue(null));
        client.queues.setQueues(List.of());
        assertEquals("dev_queue", resolver.resolveQueue(" "));
    }
}
