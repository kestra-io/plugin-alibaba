package io.kestra.plugin.alibaba.emr;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import com.aliyun.emr_serverless_spark20230808.models.ListExecutorLogsResponseBody;
import com.aliyun.emr_serverless_spark20230808.models.ListExecutorLogsResponseBody.ListExecutorLogsResponseBodyLogs;
import com.aliyun.emr_serverless_spark20230808.models.ListLogContentsResponseBody.ListLogContentsResponseBodyListLogContent;
import com.aliyun.emr_serverless_spark20230808.models.ListLogContentsResponseBody.ListLogContentsResponseBodyListLogContentContents;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class GetJobLogsTest {
    private static class Fixture implements GetJobLogs.Logs {
        final List<String> files;
        final List<Integer> offsets = new ArrayList<>();

        Fixture(String... files) {
            this.files = List.of(files);
        }

        public ListExecutorLogsResponseBody list(String token) {
            int file = token == null ? 0 : Integer.parseInt(token);
            if (files.isEmpty()) return new ListExecutorLogsResponseBody();
            return new ListExecutorLogsResponseBody()
                .setLogs(List.of(new ListExecutorLogsResponseBodyLogs().setFileName(Integer.toString(file))))
                .setNextToken(file + 1 < files.size() ? Integer.toString(file + 1) : null);
        }

        public ListLogContentsResponseBodyListLogContent read(String file, int offset, int length) {
            offsets.add(offset);
            byte[] bytes = files.get(Integer.parseInt(file)).getBytes(StandardCharsets.UTF_8);
            int count = Math.min(length, bytes.length - offset);
            var line = new ListLogContentsResponseBodyListLogContentContents()
                .setLineContent(new String(bytes, offset, count, StandardCharsets.UTF_8));
            return new ListLogContentsResponseBodyListLogContent().setTotalLength((long) bytes.length)
                .setContents(List.of(line));
        }
    }

    @Test void readsPaginatedFilesWithActualByteOffsetsAndNoExtraNewlines() throws Exception {
        var logs = new Fixture("你\nα", "end") {
            @Override public ListLogContentsResponseBodyListLogContent read(String file, int offset, int length) {
                return super.read(file, offset, Math.min(4, length));
            }
        };
        var out = new ByteArrayOutputStream();
        var result = GetJobLogs.download(logs, 9, out);
        assertEquals(new GetJobLogs.Snapshot(9, false), result);
        assertEquals("你\nαend", out.toString(StandardCharsets.UTF_8));
        assertEquals(List.of(0, 4, 0), logs.offsets);
    }

    @Test void byteBudgetSpansFilesAndNeverSplitsUtf8() throws Exception {
        var out = new ByteArrayOutputStream();
        var logs = new Fixture("AB", "中🙂!", "unused");
        assertEquals(new GetJobLogs.Snapshot(5, true), GetJobLogs.download(logs, 7, out));
        assertEquals("AB中", out.toString(StandardCharsets.UTF_8));
        assertEquals(List.of(0, 0), logs.offsets);
        out.reset();
        assertEquals(new GetJobLogs.Snapshot(0, true), GetJobLogs.download(new Fixture("中"), 1, out));
        assertEquals(0, out.size());
    }

    @Test void characterAtApiReadBoundarySurvivesServerSideRangeDecoding() throws Exception {
        int mib = 1024 * 1024;
        String content = "a".repeat(mib - 2) + "中🙂last";
        var logs = new Fixture(content);
        var out = new ByteArrayOutputStream();
        var result = GetJobLogs.download(logs, 2 * mib, out);
        assertFalse(result.truncated());
        assertEquals(2, logs.offsets.size());
        assertArrayEquals(content.getBytes(StandardCharsets.UTF_8), out.toByteArray());
    }

    @Test void emptyPagesAndNonAdvancingReadsFailWithoutLeakingContents() {
        var out = new ByteArrayOutputStream();
        assertThrows(IOException.class, () -> GetJobLogs.download(new Fixture(), 100, out));
        var logs = new Fixture("sensitive") {
            @Override public ListLogContentsResponseBodyListLogContent read(String file, int offset, int length) {
                return super.read(file, offset, 0);
            }
        };
        var failure = assertThrows(IOException.class, () -> GetJobLogs.download(logs, 100, out));
        assertFalse(failure.getMessage().contains("sensitive"));
        assertEquals(1, logs.offsets.size());
    }

    @Test void stopsRepeatedTokensAndRejectsUnboundedDownloads() {
        var logs = new Fixture("first", "second") {
            @Override public ListExecutorLogsResponseBody list(String token) {
                return super.list(token).setNextToken("1");
            }
        };
        var out = new ByteArrayOutputStream();
        assertThrows(IllegalArgumentException.class, () -> GetJobLogs.download(logs, 0, out));
        assertThrows(IllegalArgumentException.class, () -> GetJobLogs.download(logs, 16777217, out));
        assertThrows(IOException.class, () -> GetJobLogs.download(logs, 100, out));
    }
}
