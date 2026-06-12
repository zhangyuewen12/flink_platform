```shell
mvn -pl flink-launcher-core clean install -DskipTests
mvn -pl flink-example -am clean package -DskipTests

./bin/flink run-application \
  -t yarn-application \
  -Denv.java.opts.all=-Dstreaming.profiles.active=prd \
  -c com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain \
  /Users/ywzhang/github_project/flink_platform/flink-example/target/flink-example-1.0-SNAPSHOT-job.jar \
  --jobName kafkaWordCount
```