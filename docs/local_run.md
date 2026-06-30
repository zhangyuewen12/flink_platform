```shell
mvn -pl flink-launcher-core clean install -DskipTests
mvn -pl flink-example -am clean package -DskipTests

JOB_JAR=/Users/ywzhang/github_project/flink_platform/flink-example/target/flink-example-1.0-SNAPSHOT-job.jar
JOB_NAME=kafkaWordCount
FLINK_RUN_OPTIONS=$(
  java -cp "$JOB_JAR" \
    com.bocom.rdss.core.streaming.launcher.submit.FlinkRunOptionsPrinter \
    --jobName "$JOB_NAME"
)

./bin/flink run-application \
  -t yarn-application \
  $FLINK_RUN_OPTIONS \
  -c com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain \
  "$JOB_JAR" \
  --jobName "$JOB_NAME"
```
