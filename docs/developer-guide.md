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
  type: flinkstreaming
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
job.type=flinkstreaming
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
flinkstreaming                DataStream 作业
flinksql / sql / table       Flink SQL 作业
flinkstreamtable             Stream + Table 混合作业
```

### 3.2 读取参数

在作业中通过 runtime 获取参数：

```java
String env = runtime.parameter().get("env", "local");
```

`app.env` 会变成 `env`，因为框架会剥离 `app.` 前缀后放入运行参数。

### 3.3 通用 SQL 文件读取

SQL 文件读取不是 StreamTable 的专属能力。所有运行时对象都继承自通用 `JobRuntime`，因此 DataStream、Flink SQL、StreamTable 作业都可以在任意阶段读取当前作业目录下的 SQL 文件内容，开发者自行决定什么时候执行、用什么方式执行。

默认目录：

```text
src/main/resources/stream/{jobName}/sql/*.sql
```

常用方法：

```text
runtime.loadSql("query.sql")      读取 stream/{jobName}/sql/query.sql，返回 SQL 字符串
runtime.discoverSql()             返回当前作业 sql 目录下发现的 SQL classpath 路径
runtime.requireSql()              要求至少存在一个 SQL 文件，否则启动时报错
```

也可以读取明确的 classpath 路径：

```java
String sql = runtime.loadSql("classpath:stream/common/sql/mysql_lookup.sql");
```

DataStream 作业中，如果 `map`、`flatMap` 或自定义函数需要访问外部 MySQL，可以在构建算子前读取 SQL 字符串，再传给函数：

```java
@Override
public void handle(DataStreamJobRuntime runtime) throws Exception {
  String lookupSql = runtime.loadSql("mysql_lookup.sql");

  runtime.env
      .fromSource(
          source(runtime, "wordInput", String.class),
          WatermarkStrategy.noWatermarks(),
          "wordInput")
      .map(new MysqlLookupMapFunction(lookupSql))
      .sinkTo(sink(runtime, "wordOutput", String.class));
}
```

这类 SQL 只负责统一管理和读取，框架不会替你判断它是 MySQL 查询、Flink SQL、DDL 还是业务模板。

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
            source(runtime, "wordInput", String.class),
            WatermarkStrategy.noWatermarks(),
            "wordInput");

    DataStream<String> output = input.map(String::toUpperCase);

    output.sinkTo(sink(runtime, "wordOutput", String.class)).name("wordOutput");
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

`AbstractManualSourceSinkDataStreamJob` 提供的快捷方法：

```text
sourceIds(runtime)                  已启用的配置化 source id
sinkIds(runtime)                    已启用的配置化 sink id
sourceEnabled(runtime, sourceId)    判断某个 source 是否启用
sinkEnabled(runtime, sinkId)        判断某个 sink 是否启用
source(runtime, sourceId, type)     按配置创建原生 Source
sink(runtime, sinkId, type)         按配置创建原生 Sink
```

不同 DataStream 作业类型装配 source 时保持统一，都显式使用 `runtime.env.fromSource(...)`：

```java
runtime.env
    .fromSource(mySource, WatermarkStrategy.noWatermarks(), "my-source")
    .name("my-source");
stream.sinkTo(new MyCustomSink()).name("my-sink");
```

也可以混合使用：source 使用配置文件，sink 使用业务代码自定义实现。

```java
@AutoService(StreamParkJob.class)
public class ConfiguredSourceCustomSinkDataStreamJob
    extends AbstractManualSourceSinkDataStreamJob {

  @Override
  public String flinkJobName() {
    return "configuredSourceCustomSink";
  }

  @Override
  public void handle(DataStreamJobRuntime runtime) {
    runtime.env
        .fromSource(
            source(runtime, "wordInput", String.class),
            WatermarkStrategy.noWatermarks(),
            "wordInput")
        .map(String::toUpperCase)
        .sinkTo(new MyCustomSink())
        .name("customSink");
  }
}
```

对应配置只声明 source：

```yaml
source:
  wordInput:
    enabled: true
    type: kafka
    topic: wordcount-input
    group:
      id: configured-source-custom-sink
```

多 source / sink 可以通过配置控制是否启用：

```yaml
source:
  mainInput:
    enabled: true
    type: kafka
    topic: main-topic
  replayInput:
    enabled: false
    type: kafka
    topic: replay-topic

sink:
  kafkaOutput:
    enabled: true
    type: kafka
    topic: output-topic
  debugOutput:
    enabled: false
    type: kafka
    topic: debug-topic
```

`enabled` 默认值为 `true`。禁用后的 source/sink 不会出现在 `sourceIds(runtime)` / `sinkIds(runtime)` 中；如果直接获取已禁用的 id，框架会抛出明确异常。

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

Kafka source 使用 `KafkaRecordDeserializationSchema` 反序列化完整 `ConsumerRecord<byte[], byte[]>`。默认行为：

```text
source(..., String.class)              输出 Kafka value 的 UTF-8 字符串
source(..., MyPojo.class)              将 Kafka value 当作 JSON 反序列化为 MyPojo
source(..., KafkaRecordMessage.class)  输出包含 key/value/topic/partition/offset/timestamp/headers 的消息对象
```

需要 Kafka key 或 offset 时：

```java
DataStream<KafkaRecordMessage> input =
    runtime.env.fromSource(
        source(runtime, "wordInput", KafkaRecordMessage.class),
        WatermarkStrategy.noWatermarks(),
        "wordInput");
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

框架会按文件名排序执行 `.sql` 文件。每个 `.sql` 文件只放一条 SQL 语句；如果需要多条 SQL，请拆成多个文件。

执行规则：

```text
SET 语句会写入 TableConfig
其他语句会直接 executeSql
文件末尾分号可有可无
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

### 7.1 DataStream View 字段名转换

Java Bean 通常使用驼峰字段，例如 `wordLength`；库表字段通常使用大写下划线，例如 `WORD_LENGTH`。StreamTable 作业可以开启自动字段名转换，让 POJO 字段映射成数据库风格列名。

配置方式：

```yaml
app:
  table:
    view:
      field-name-conversion:
        enabled: true
```

开启后：

```java
public static final class WordRecord {
  public String word;
  public int wordLength;
}

runtime.tableEnv.createTemporaryView("word_view", words);
```

会等价于使用 `Schema.newBuilder().columnByExpression(...)` 注册字段：

```text
word       -> WORD
wordLength -> WORD_LENGTH
```

SQL 中可以直接使用数据库风格字段名：

```sql
SELECT WORD, WORD_LENGTH
FROM word_view
```

如果不希望全局开启，也可以在单次调用中显式控制：

```java
runtime.tableEnv.createTemporaryView("word_view", words, true);
runtime.tableEnv.fromDataStream(words, true);
```

该能力主要面向 Java Bean / POJO 类型。简单类型、Row、Tuple 或 Flink 内置类型建议继续显式传入 `Schema`。

配置 Kafka source、DataStream map 后转 Table view，再由开发者显式执行 SQL 文件的样例：

```java
@AutoService(StreamParkJob.class)
public class KafkaMapToTableInsertStreamTableJob extends AbstractStreamTableJob {

  @Override
  public String flinkJobName() {
    return "kafkaMapToTableInsert";
  }

  @Override
  public void handle(StreamTableJobRuntime runtime) throws Exception {
    DataStream<WordRecord> words =
        runtime.streamEnv
            .fromSource(
                runtime.source("wordInput", String.class),
                WatermarkStrategy.noWatermarks(),
                "wordInput")
            .map(value -> new WordRecord(value.toUpperCase(), value.length()))
            .returns(WordRecord.class);

    runtime.tableEnv.createTemporaryView("word_view", words);
    executeSql(runtime, "001_create_print_sink.sql");
    executeSql(runtime, "002_insert_word.sql");
  }
}
```

对应作业配置：

```yaml
job:
  type: flinkstreamtable
  name: kafkaMapToTableInsert

app:
  table:
    view:
      field-name-conversion:
        enabled: true
```

SQL 文件放在作业目录下。`executeSql(runtime, "001_create_print_sink.sql")` 会自动读取当前作业目录下的 `sql/001_create_print_sink.sql` 后交给 Table 环境执行：

```text
src/main/resources/stream/kafkaMapToTableInsert/sql/001_create_print_sink.sql
src/main/resources/stream/kafkaMapToTableInsert/sql/002_insert_word.sql
```

这种方式不会假定 SQL 一定最后执行。开发者可以在任意阶段调用：

```text
runtime.loadSql("query.sql")        通用方法，只读取 SQL 内容
loadSql(runtime, "query.sql")       StreamTable 基类快捷方法，只读取 SQL 内容
executeSql(runtime, "insert.sql")   读取并执行单个 SQL 文件
executeAllSql(runtime)              按文件名排序执行当前作业 sql 目录下所有 SQL 文件
```

`001_create_print_sink.sql`：

```sql
CREATE TEMPORARY TABLE print_word_sink (
  WORD STRING,
  WORD_LENGTH INT
) WITH (
  'connector' = 'print'
);
```

`002_insert_word.sql`：

```sql
INSERT INTO print_word_sink
SELECT WORD, WORD_LENGTH
FROM word_view;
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

YARN Application 模式下，JobManager / TaskManager 内存、slot、队列、classloader 等
`-D` 参数会在 Flink CLI 创建集群时被读取。此时业务 main class 还没有启动，
因此 `UnifiedJobMain` 在 jar 内读取 `application.yaml` 已经太晚。

如果这些参数维护在 `stream/{jobName}/application.yaml` 的 `flink.property.*` 下，
需要先从 job jar 中展开为 Flink CLI 参数：

```bash
JOB_JAR=flink-example/target/flink-example-1.0-SNAPSHOT-job.jar
JOB_NAME=kafkaWordCount

FLINK_RUN_OPTIONS=$(
  java -cp "$JOB_JAR" \
    com.bocom.rdss.core.streaming.launcher.submit.FlinkRunOptionsPrinter \
    --jobName "$JOB_NAME"
)
```

然后提交：

```bash
flink run-application \
  -t yarn-application \
  $FLINK_RUN_OPTIONS \
  -c com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain \
  "$JOB_JAR" \
  --jobName "$JOB_NAME"
```

说明：

```text
-t yarn-application                         使用 YARN Application 模式
$FLINK_RUN_OPTIONS                          从 jar 内 application.yaml 展开的 flink.property.*
-c UnifiedJobMain                           使用框架统一入口
--jobName kafkaWordCount                    读取 stream/kafkaWordCount/application.yaml
```

注意：`FlinkRunOptionsPrinter` 会逐行输出 `-Dkey=value`，适合命令替换后作为 shell 参数展开。
为了避免 shell 参数拆分歧义，`flink.property.*` 的 key 和 value 不应包含空白字符。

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
是否遵守单文件单 SQL 语句
```
