# Flink 作业开发者使用文档

本文档面向基于 Flink 1.17 的作业开发者，说明如何使用本框架开发 DataStream、Flink SQL、StreamTable 混合作业，以及如何本地运行、编译和提交到 YARN Application。

## 1. 项目结构

```text
flink_platform
├── flink-launcher-core     # 框架核心：统一入口、配置加载、作业接口、运行时封装、连接器工厂
├── flink-example           # 示例作业：DataStream、Kafka WordCount、自定义 Source/Sink
└── docs                    # 开发文档
```

核心入口类：

```text
com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain
```

所有作业统一通过 `--jobName` 启动。框架会按如下路径加载配置：

```text
classpath:stream/{jobName}/application.yaml
```

例如：

```text
--jobName kafkaWordCount
```

对应配置文件：

```text
flink-example/src/main/resources/stream/kafkaWordCount/application.yaml
```

## 2. 开发流程总览

1. 新建作业类。
2. 选择作业类型并实现对应接口或继承抽象类。
3. 使用 `@AutoService(StreamParkJob.class)` 注册 Java 作业入口。
4. 覆盖 `flinkJobName()`，返回稳定的业务作业名。
5. 在 `src/main/resources/stream/{jobName}/application.yaml` 中声明 `job.type`、Flink 参数、业务参数、source/sink。
6. 本地运行验证。
7. 编译打包。
8. 使用 Flink CLI 提交到 YARN Application。

注意：纯 Flink SQL 作业不需要写 Java 作业类，配置 `job.type: flinksql` 后放置 SQL 文件即可。

## 3. 通用配置

### 3.1 application.yaml

最小配置：

```yaml
job:
  type: datastream
  name: kafkaWordCount

flink:
  property:
    parallelism:
      default: 1

app:
  env: local
```

配置会被扁平化为点分 key：

```text
job.type=datastream
flink.property.parallelism.default=1
app.env=local
```

配置分区含义：

```text
job.*             作业元信息，至少需要 job.type
flink.property.*  写入 Flink Configuration，例如 parallelism.default
flink.table.*     写入 Table/SQL 环境配置
app.*             业务自定义参数，可通过 runtime.parameter() 读取
sql.*             SQL 作业参数，可通过 runtime.parameter() 读取
source.*          Source 连接器配置
sink.*            Sink 连接器配置
```

支持的 `job.type`：

```text
datastream / streaming       DataStream 作业
flinksql / sql / table       Flink SQL 作业
streamtable / streamtablesql Stream + Table 混合作业
```

### 3.2 读取参数

在作业中通过 runtime 获取参数：

```java
String env = runtime.parameter().get("env", "local");
```

`app.env` 会变成 `env`，因为框架会剥离 `app.` 前缀后放入运行参数。

## 4. DataStream 作业

DataStream 作业适合 Java/Scala API 编写的流处理任务。

### 4.1 简化开发：继承 AbstractConfiguredSourceSinkDataStreamJob

适合“一个配置化 source -> transform -> 一个配置化 sink”的常见场景。

示例：

```java
package com.bocom.rdss.core.streaming.launcher.examples;

import com.bocom.rdss.core.streaming.launcher.api.AbstractConfiguredSourceSinkDataStreamJob;
import com.bocom.rdss.core.streaming.launcher.api.StreamParkJob;
import com.bocom.rdss.core.streaming.launcher.runtime.DataStreamJobRuntime;

import com.google.auto.service.AutoService;
import org.apache.flink.streaming.api.datastream.DataStream;

@AutoService(StreamParkJob.class)
public class MyWordCountJob extends AbstractConfiguredSourceSinkDataStreamJob<String, String> {

  @Override
  public String flinkJobName() {
    return "myWordCount";
  }

  @Override
  public Class<String> inputType() {
    return String.class;
  }

  @Override
  public Class<String> outputType() {
    return String.class;
  }

  @Override
  public DataStream<String> transform(DataStream<String> input, DataStreamJobRuntime runtime) {
    return input.map(value -> value.toUpperCase());
  }
}
```

必须实现的方法：

```text
flinkJobName()  作业发现名，必须与 --jobName 对应
inputType()     Source 输出类型
outputType()    Sink 输入类型
transform()     业务转换逻辑
```

可选覆盖的方法：

```text
sourceId()            多个 source 时指定 source id
sinkId()              多个 sink 时指定 sink id
watermarkStrategy()   指定 WatermarkStrategy
config()              创建 StreamExecutionEnvironment 前配置环境
init()                前置检查或初始化资源
destroy()             作业结束前释放资源
```

如果 YAML 中只有一个 source 和一个 sink，可以不覆盖 `sourceId()` 和 `sinkId()`，框架会自动推断。

### 4.2 完整开发：继承 AbstractManualSourceSinkDataStreamJob 或实现 DataStreamJob

适合多 source、多 sink、自定义拓扑或不希望框架自动挂载 sink 的场景。

```java
import com.bocom.rdss.core.streaming.launcher.api.AbstractManualSourceSinkDataStreamJob;

@AutoService(StreamParkJob.class)
public class MyDataStreamJob extends AbstractManualSourceSinkDataStreamJob {

  @Override
  public String flinkJobName() {
    return "myDataStream";
  }

  @Override
  public void handle(DataStreamJobRuntime runtime) throws Exception {
    DataStream<String> input =
        runtime.env.fromSource(
            runtime.source("wordInput", String.class),
            WatermarkStrategy.noWatermarks(),
            "wordInput");

    input
        .map(String::toUpperCase)
        .sinkTo(runtime.sink("wordOutput", String.class))
        .name("wordOutput");
  }
}
```

必须实现：

```text
flinkJobName()
handle(DataStreamJobRuntime runtime)
```

`DataStreamJobRuntime` 常用对象：

```text
runtime.env                         DataStreamContext，包装 StreamExecutionEnvironment
runtime.env.streamExecutionEnvironment()  获取底层 Flink StreamExecutionEnvironment
runtime.parameter()                 启动参数和 app/sql/job 参数
runtime.source()                    SourceFactory
runtime.sink()                      SinkFactory
runtime.source(sourceId, type)      按配置创建 Source
runtime.sink(sinkId, type)          按配置创建 Sink
```

### 4.3 Kafka Source/Sink 配置

```yaml
source:
  wordInput:
    type: kafka
    topic: wordcount-input
    group:
      id: streampark-kafka-wordcount
    startup:
      mode: latest
    preflight:
      enabled: true
    properties:
      request:
        timeout:
          ms: 5000
      default:
        api:
          timeout:
            ms: 5000

sink:
  wordOutput:
    type: kafka
    topic: wordcount-output
    delivery:
      guarantee: at-least-once
    properties:
      request:
        timeout:
          ms: 5000
```

Kafka source 支持：

```text
topic / topics                    单 topic 或逗号分隔多 topic
group.id                          消费组；不配置时默认 source id
startup.mode                      latest、earliest、committed-offsets、group-offsets、timestamp
startup.timestamp                 startup.mode=timestamp 时必填
bootstrap.servers                 可在 source/sink 内单独配置
properties.*                      Kafka 原生 properties
preflight.enabled                 是否启动前检查 topic 元数据，默认 true
```

如果没有在 source/sink 内配置 `bootstrap.servers`，会读取系统属性或 classpath properties 中的：

```text
kafka.bootstrap.servers
```

## 5. Flink SQL 作业

Flink SQL 作业适合纯 SQL 或 Table SQL 任务。该类型不需要 Java 作业类，框架会使用内置 `ConfigDrivenTableSqlJob`。

### 5.1 配置

```yaml
job:
  type: flinksql
  name: mySqlJob

flink:
  property:
    parallelism:
      default: 1
  table:
    local-time-zone: Asia/Shanghai

sql:
  checkpoint: enabled
```

SQL 文件路径：

```text
src/main/resources/stream/{jobName}/sql/*.sql
```

例如：

```text
src/main/resources/stream/mySqlJob/sql/001_create_source.sql
src/main/resources/stream/mySqlJob/sql/002_create_sink.sql
src/main/resources/stream/mySqlJob/sql/003_insert.sql
```

框架会按文件名排序执行 `.sql` 文件。

执行规则：

```text
SET 语句会写入 TableConfig
INSERT 语句会加入 StatementSet，最后统一 execute
非 INSERT 语句会直接 executeSql
```

### 5.2 SQL 示例

```sql
CREATE TABLE source_table (
  word STRING
) WITH (
  'connector' = 'datagen'
);

CREATE TABLE sink_table (
  word STRING
) WITH (
  'connector' = 'print'
);

INSERT INTO sink_table
SELECT word FROM source_table;
```

## 6. 自定义 TableSqlJob

如果 SQL 作业需要注册函数、动态拼 SQL，或使用 Table API，可以实现 `TableSqlJob`。

```java
@AutoService(StreamParkJob.class)
public class MyTableJob implements TableSqlJob {

  @Override
  public String flinkJobName() {
    return "myTableJob";
  }

  @Override
  public void init(TableSqlJobRuntime runtime) {
    runtime.tableEnv.createTemporarySystemFunction("my_func", MyFunction.class);
  }

  @Override
  public boolean autoExecuteSqlFiles() {
    return true;
  }

  @Override
  public void handle(TableSqlJobRuntime runtime) {
    runtime.tableEnv.executeSql("SELECT 1");
  }
}
```

常用方法：

```text
config()                 创建 TableEnvironment 前配置 TableConfig
init()                   注册函数、校验参数
autoExecuteSqlFiles()    是否自动执行 stream/{jobName}/sql/*.sql，默认 true
handle()                 自定义 SQL / Table API 逻辑
destroy()                释放资源
```

## 7. StreamTable 混合作业

StreamTable 作业适合同时使用 DataStream 和 Table API 的场景。

```java
@AutoService(StreamParkJob.class)
public class MyStreamTableJob implements StreamTableSqlJob {

  @Override
  public String flinkJobName() {
    return "myStreamTable";
  }

  @Override
  public void handle(StreamTableSqlJobRuntime runtime) throws Exception {
    DataStream<String> input = runtime.streamEnv.fromElements("a", "b", "c");
    runtime.tableEnv.createTemporaryView("input_view", input);
    runtime.tableEnv.executeSql("SELECT * FROM input_view").print();
  }
}
```

必须实现：

```text
flinkJobName()
handle(StreamTableSqlJobRuntime runtime)
```

可选方法：

```text
configStream()  配置 DataStream 侧环境
configTable()   配置 Table 侧环境
init()          两套环境创建后的初始化
destroy()       资源释放
```

`StreamTableSqlJobRuntime` 常用对象：

```text
runtime.streamEnv  DataStreamContext
runtime.tableEnv   StreamTableSqlContext
runtime.parameter()
```

## 8. 本地运行

### 8.1 IDE 运行

主类：

```text
com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain
```

Program arguments：

```text
--jobName kafkaWordCount
```

VM options：

```text
-Dstreaming.profiles.active=dev
```

本地默认 profile 是 `dev`，框架默认使用 `execution.target=local`。

### 8.2 命令行运行

先编译并安装当前 reactor 到本地 Maven 仓库：

```bash
mvn -q -DskipTests install
```

生成 example 模块运行 classpath：

```bash
mvn -q -pl flink-example dependency:build-classpath \
  -Dmdep.outputFile=target/classpath.txt
```

启动作业：

```bash
java \
  -Dstreaming.profiles.active=dev \
  -cp "flink-example/target/classes:flink-launcher-core/target/classes:$(cat flink-example/target/classpath.txt)" \
  com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain \
  --jobName kafkaWordCount
```

如果本地没有 Kafka，可临时关闭 source 预检：

```yaml
source:
  wordInput:
    preflight:
      enabled: false
```

## 9. 编译打包

完整编译和测试：

```bash
mvn clean test
```

跳过测试打包：

```bash
mvn clean package -DskipTests
```

只打 example 模块和它依赖的 core：

```bash
mvn -pl flink-example -am clean package -DskipTests
```

当前构建会生成普通 jar 和可提交到集群的 job jar：

```text
flink-launcher-core/target/flink-launcher-core-1.0-SNAPSHOT.jar
flink-example/target/flink-example-1.0-SNAPSHOT.jar
flink-example/target/flink-example-1.0-SNAPSHOT-job.jar
```

`flink-example-1.0-SNAPSHOT.jar` 是普通业务 jar，只包含 example 模块自身 class 和资源；`flink-example-1.0-SNAPSHOT-job.jar` 是 shade 后的提交 jar，包含 `flink-launcher-core` 中的统一入口类和运行所需依赖。

注意：job jar 不应打入 Flink runtime/client 运行时类，例如 `flink-runtime`、`flink-clients`、`flink-streaming-java`。这些类由 Flink 集群提供；如果打进业务 fat jar，YARN Application 模式下容易出现 `No ExecutorFactory found` 或 Kafka Source 反序列化 `ClassCastException` 等 classloader 冲突。

提交到集群时需要确保 `flink-launcher-core` 和业务依赖在运行 classpath 中。常见做法：

```text
1. 将 flink-launcher-core 和公共依赖放入 Flink 集群 lib 目录
2. 为业务模块配置 shade/assembly，生成包含业务依赖的 job jar
3. 使用 Flink CLI 的 -C 添加额外 classpath URL
```

生产环境推荐使用第 2 种方式，为每个业务模块生成可提交的 job jar。

## 10. YARN Application 提交

### 10.1 前置条件

提交机器需要具备：

```text
Flink 1.17 客户端
HADOOP_CONF_DIR 或 YARN_CONF_DIR
可访问的 HDFS/YARN/Kafka/Hive 环境
业务 jar 中包含作业类、application.yaml、SQL 文件和必要依赖
```

确认环境：

```bash
flink --version
yarn application -list
```

### 10.2 基础提交命令

```bash
flink run-application \
  -t yarn-application \
  -Dparallelism.default=1 \
  -Djobmanager.memory.process.size=1024m \
  -Dtaskmanager.memory.process.size=2048m \
  -Dtaskmanager.numberOfTaskSlots=2 \
  -Denv.java.opts.all=-Dstreaming.profiles.active=prd \
  -c com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain \
  flink-example/target/flink-example-1.0-SNAPSHOT-job.jar \
  --jobName kafkaWordCount
```

说明：

```text
-t yarn-application                         使用 YARN Application 模式
-c UnifiedJobMain                           使用框架统一入口
-Denv.java.opts.all=-Dstreaming...=prd      让应用侧 JVM 使用 prd profile
--jobName kafkaWordCount                    读取 stream/kafkaWordCount/application.yaml
```

如果提交 jar 不是 fat jar，需要额外提供 core 和依赖。例如通过 `-C` 添加 classpath URL：

```bash
flink run-application \
  -t yarn-application \
  -C file:///opt/flink/usrlib/flink-launcher-core-1.0-SNAPSHOT.jar \
  -c com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain \
  flink-example/target/flink-example-1.0-SNAPSHOT.jar \
  --jobName kafkaWordCount
```

实际生产建议把公共框架 jar 放入 Flink 镜像或集群 `lib`，业务 jar 只携带业务代码和业务私有依赖。

### 10.3 Flink SQL 作业提交

假设作业名为 `mySqlJob`，资源结构如下：

```text
src/main/resources/stream/mySqlJob/application.yaml
src/main/resources/stream/mySqlJob/sql/001_create.sql
src/main/resources/stream/mySqlJob/sql/002_insert.sql
```

提交命令：

```bash
flink run-application \
  -t yarn-application \
  -Denv.java.opts.all=-Dstreaming.profiles.active=prd \
  -c com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain \
  flink-example/target/flink-example-1.0-SNAPSHOT-job.jar \
  --jobName mySqlJob
```

## 11. 日志配置

示例模块已提供：

```text
flink-example/src/main/resources/log4j2.properties
```

默认行为：

```text
root logger: INFO
com.bocom.rdss.core.streaming.launcher: INFO
org.apache.flink: INFO
org.apache.kafka: ERROR
```

启动后应能看到类似日志：

```text
Loaded launch spec: jobName=kafkaWordCount, jobType=STREAMING
Dispatching job: name=kafkaWordCount, type=STREAMING
Starting DataStream job lifecycle: kafkaWordCount
Submitting Flink DataStream application: kafkaWordCount
```

## 12. 常见问题

### 12.1 找不到 application.yaml

错误特征：

```text
Config file not found. Please set --jobName and provide classpath resource stream/{jobName}/application.yaml
```

检查：

```text
--jobName 是否正确
resources 路径是否为 stream/{jobName}/application.yaml
文件是否被打进 jar
```

### 12.2 找不到 DataStream / StreamTable 作业类

检查：

```text
作业类是否添加 @AutoService(StreamParkJob.class)
flinkJobName() 是否与 --jobName 一致
是否重新 mvn clean package
target/classes/META-INF/services/com.bocom.rdss.core.streaming.launcher.api.StreamParkJob 是否存在
```

### 12.3 Kafka 连接失败

错误特征：

```text
Unable to read Kafka metadata for source ...
```

检查：

```text
kafka.bootstrap.servers 是否正确
topic 是否已创建
网络和 ACL 是否允许访问
本地调试是否需要 source.{id}.preflight.enabled=false
```

### 12.4 YARN 上 ClassNotFound

检查：

```text
提交 jar 是否包含业务类
flink-launcher-core 是否在集群 classpath 中
Kafka/Hive/Jackson/SnakeYAML 等依赖是否在 classpath 中
是否使用了 fat jar 或 Flink -C 添加依赖
```

### 12.5 SQL 文件未执行

检查：

```text
job.type 是否为 flinksql/sql/table，或自定义 TableSqlJob.autoExecuteSqlFiles() 是否返回 true
SQL 文件是否位于 stream/{jobName}/sql/*.sql
文件名排序是否符合执行顺序
INSERT 语句是否完整以分号结尾
```
