package io.kestra.plugin.alibaba.emr;

import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class SparkOptionsTest {
    @Test void emptyOptionsAreOptional() {
        var empty = new SparkOptions(Map.of(), null, Map.of());
        assertEquals(empty, SparkOptions.parse(null));
        assertEquals(empty, SparkOptions.parse("   \n\t"));
    }

    @Test void normalizesMixedFlagsAndLastConfWins() {
        var result = SparkOptions.parse("""
            --class=com.example.Main --name '每日 ETL'
            --driver-cores 1 --driver-memory=4g --executor-cores 2 --executor-memory 8g --num-executors 5
            --conf spark.driver.cores=3 -c spark.driver.memory=6g --driver-memory 10g
            --conf=spark.executor.extraJavaOptions="-Durl=a=b -Dlabel=test"
            """);
        assertEquals("com.example.Main", result.mainClass());
        assertEquals(Map.of(
            "spark.app.name", "每日 ETL",
            "spark.driver.cores", "3", "spark.driver.memory", "10g",
            "spark.executor.cores", "2", "spark.executor.memory", "8g",
            "spark.executor.instances", "5",
            "spark.executor.extraJavaOptions", "-Durl=a=b -Dlabel=test"), result.conf());
    }

    @Test void mapsResourcesAndDependenciesWithoutMixingPackagesAndRepositories() {
        var conf = SparkOptions.parse("""
            --packages org.example:library:1.0 --repositories https://example.org/m2
            --exclude-packages org.example:other --driver-class-path oss://bucket/lib.jar
            --files oss://b/a,oss://b/b --archives oss://b/archive.zip#dist
            --jars oss://b/app.jar --py-files oss://b/scripts.zip
            """).conf();
        assertEquals(Map.of("spark.jars.packages", "org.example:library:1.0",
            "spark.jars.repositories", "https://example.org/m2", "spark.jars.excludes", "org.example:other",
            "spark.emr.serverless.user.defined.jars", "oss://bucket/lib.jar",
            "spark.files", "oss://b/a,oss://b/b", "spark.archives", "oss://b/archive.zip#dist",
            "spark.jars", "oss://b/app.jar", "spark.submit.pyFiles", "oss://b/scripts.zip"), conf);
    }

    @Test void parsesServerlessOptionsAndSqlVariables() {
        var result = SparkOptions.parse("""
            --enable-template --template-name "spark 3" --queue dev_queue --network-service-id net-1
            --release-version "esr-3.5.2" --timeout 300 -d dt=20261215 --define dt=20261216
            --hivevar 'key=a=b c' -hivevar t=spark
            """);
        assertEquals(Map.of("spark.emr.serverless.template.enabled", "true",
            "spark.emr.serverless.templateName", "spark 3",
            "spark.emr.serverless.queue", "dev_queue",
            "spark.emr.serverless.network.service.name", "net-1",
            "spark.emr.serverless.releaseVersion", "esr-3.5.2",
            "spark.emr.JR_TIMEOUT", "300"), result.conf());
        assertEquals(Map.of("dt", "20261216", "key", "a=b c", "t", "spark"), result.defines());
        assertEquals("t-1", SparkOptions.parse("--template-id=t-1").conf().get("spark.emr.serverless.templateId"));
    }

    @Test void handlesEscapedWhitespaceLineContinuationAndLiteralValues() {
        var conf = SparkOptions.parse("--name escaped\\ space \\\n --conf 'spark.x=$HOME\\tmp' "
            + "--driver-java-options \"-Dmsg=\\\"hello world\\\" -Dregex=\\d+\"").conf();
        assertEquals("escaped space", conf.get("spark.app.name"));
        assertEquals("$HOME\\tmp", conf.get("spark.x"));
        assertEquals("-Dmsg=\"hello world\" -Dregex=\\d+", conf.get("spark.driver.extraJavaOptions"));
        assertEquals("--add-opens=java.base/java.nio=ALL-UNNAMED",
            SparkOptions.parse("--driver-java-options '--add-opens=java.base/java.nio=ALL-UNNAMED'")
                .conf().get("spark.driver.extraJavaOptions"));
    }

    @Test void rejectsInvalidOrUnmappedInputWithoutLoggingValues() {
        for (String invalid : new String[] {
            "--conf", "--conf key", "-c =value", "-d key=", "--conf 'a b=1'", "--queue --name test",
            "--class X --class Y", "--class 'X Y'", "--name=", "--name ''", "--name test\\", "--name 'unclosed",
            "--name \"unterminated", "--enable-template=false", "--master local", "--deploy-mode client",
            "--unsupported=privateValue", "privateValue", "--class X oss://b/job.jar"
        }) {
            var ex = assertThrows(IllegalArgumentException.class, () -> SparkOptions.parse(invalid), invalid);
            assertFalse(ex.getMessage().contains("privateValue"));
        }
    }
}
