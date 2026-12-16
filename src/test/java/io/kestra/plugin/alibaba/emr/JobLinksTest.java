package io.kestra.plugin.alibaba.emr;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class JobLinksTest {
    @Test void preservesTheSignedPathAndQueryWhenUpgradingToHttps() {
        String link = "http://spark-ui.example.aliyun.com/history/a?token=a%2Fb%3D&lang=zh";
        assertEquals("https" + link.substring(4), SparkApi.link(link, true));
        assertNull(SparkApi.link("http://example.com/log?token=private", true));
        assertNull(SparkApi.link(link, false));
    }

    @Test void rejectsBadLinksAndKeepsUnsignedOssReferences() {
        for (var link : new String[] { "", "javascript:alert(1)", "file:///etc/passwd", "not a url",
                "https://user@example.com/a", "oss://bucket/log?x=123" }) {
            assertNull(SparkApi.link(link, true));
        }
        assertEquals("oss://bucket/log", SparkApi.link("oss://bucket/log", false));
    }

    @Test void recognizesEveryLogStreamAndRejectsArbitraryNames() {
        for (var stream : new String[] { "stdout", "stderr", "log4j", "startup" }) {
            assertEquals(stream, GetJobLogs.normalize(stream));
        }
        assertEquals("log4j", GetJobLogs.normalize("SysLog"));
        assertThrows(IllegalArgumentException.class, () -> GetJobLogs.normalize("../startup"));
    }
}
