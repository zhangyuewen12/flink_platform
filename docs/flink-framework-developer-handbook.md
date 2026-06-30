# Flink 1.17 开发框架开发者手册

本文档面向 Flink 作业开发、升级、部署和运维人员，介绍当前开发框架的工程结构、依赖策略、开发规范、编译运行、生产发布、运维监控，以及公司原 Flink 1.15 作业升级到 Flink 1.17 时需要关注的改造点。

如果只想快速开发一个新作业，请先阅读 `docs/developer-guide.md`；本文档更偏团队级总手册和迁移检查清单。

## 1. 背景与目标

公司原有 Flink 作业以 Flink 1.15 为主，作业入口、配置方式、依赖打包、提交命令和运维标准可能分散在各个项目中。升级到 Flink 1.17 后，推荐统一使用本工程提供的开发框架，将作业开发收敛到统一入口、统一配置、统一打包和统一运行方式。

本框架目标：

```text
统一入口      所有作业通过 UnifiedJobMain 启动
统一参数      所有作业通过 --jobName 选择配置目录
统一配置      每个作业使用 stream/{jobName}/application.yaml
统一开发模型  支持 DataStream、Flink SQL、StreamTable 混合作业
统一依赖策略  Flink/Hadoop 等集群依赖由集群提供，业务依赖由 job jar 携带
统一运维口径  统一日志、指标、告警、发布和回滚检查项
```

升级工作分两类：

```text
新开发        使用当前 Flink 1.17 开发框架开发新作业
存量升级      将原 Flink 1.15 作业迁移到 Flink 1.17 组件和当前框架
```

## 2. 工程介绍

当前工程是 Maven 多模块项目：

```text
flink_platform
├── pom.xml
├── flink-launcher-core
│   └── 框架核心模块
├── flink-example
│   └── 示例作业和业务作业模板模块
└── docs
    └── 开发、运行、迁移文档
```

核心模块职责：

```text
flink-launcher-core
  统一入口 UnifiedJobMain
  作业 SPI 发现 JobDiscovery / JobRegistry
  配置加载 LauncherConfigurationLoader
  DataStream / SQL / StreamTable 运行时封装
  Kafka Source/Sink 等连接器工厂
  Flink SQL 函数 SPI 注册

flink-example
  示例 DataStream 作业
  示例 Kafka WordCount 作业
  示例自定义 Source/Sink 作业
  示例 application.yaml 和 profile properties
  shade 打包配置，生成可提交 job jar
```

统一入口类：

```text
com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain
```

统一作业配置路径：

```text
classpath:stream/{jobName}/application.yaml
```

例如启动参数：

```text
--jobName kafkaWordCount
```

对应资源文件：

```text
flink-example/src/main/resources/stream/kafkaWordCount/application.yaml
```

## 3. 框架运行流程

作业启动后的核心流程：

```text
1. Flink CLI 启动 UnifiedJobMain
2. UnifiedJobMain 读取 --jobName
3. 框架加载 stream/{jobName}/application.yaml
4. 框架合并 profile 配置，例如 streaming-app-dev.properties / streaming-app-prd.properties
5. 框架解析 job.type
6. DataStream / StreamTable 作业通过 SPI 找到对应 Java 作业类
7. Flink SQL 作业使用框架内置 SQL 执行器或自定义 TableSqlJob
8. 框架创建 Flink Runtime Context
9. 业务代码构建作业拓扑
10. 调用 env.execute(jobName) 或 StatementSet.execute()
```

作业类型：

```text
flinkstreaming                DataStream 作业
flinksql / sql / table       Flink SQL 作业
flinkstreamtable             Stream + Table 混合作业
```

## 4. 依赖介绍

### 4.1 版本基线

当前工程的主要版本由父 POM 统一管理：

```text
Java                  8
Flink                 1.17.1
Scala binary          2.12
Hive                  3.1.3
Jackson               2.13.4.2
Log4j2                2.17.2
SLF4J                 1.7.36
commons-cli           1.5.0
auto-service          1.1.1
```

团队开发时不要在业务模块随意覆盖这些版本。确实需要覆盖时，应先确认与 Flink 1.17.1、Hadoop、YARN、Kafka 客户端和生产集群 lib 的兼容性。

### 4.2 依赖作用域原则

推荐依赖策略：

```text
provided
  Flink runtime/client/API
  Hadoop 运行时
  Hive connector 中由集群提供的部分

compile
  框架核心 flink-launcher-core
  业务代码必须携带的第三方库
  Kafka connector 和 Kafka client，如果生产集群不统一提供

runtime
  本地运行需要的日志实现

test
  单元测试依赖
```

为什么 Flink 相关依赖要尽量 `provided`：

```text
Flink 集群已经提供 runtime/client/API 类。
如果业务 fat jar 再打入 flink-runtime、flink-clients、flink-streaming-java 等类，
YARN Application 模式下容易出现 ExecutorFactory 缺失、类反序列化失败、LinkageError、
ClassCastException 等 classloader 冲突。
```

当前 shade 包会生成：

```text
flink-example/target/flink-example-1.0-SNAPSHOT-job.jar
```

job jar 会包含框架核心和业务必要依赖，但会排除 Flink runtime、Hadoop、Log4j 等集群侧依赖。

### 4.3 Kafka 依赖和 ClassLoader

Flink 1.17 的 KafkaSource 使用新的 Source API，Kafka connector、Kafka client 和 Flink 用户代码类加载器之间更容易暴露重复类问题。生产建议：

```yaml
classloader.resolve-order: child-first
classloader.parent-first-patterns.additional: org.apache.kafka;org.apache.flink.connector.kafka
```

说明：

```text
child-first 是 Flink 默认推荐方式，优先加载作业 jar 中的用户依赖，便于不同作业隔离依赖。
parent-first 是 Java 默认方式，优先加载 Flink 集群 classpath 中的依赖。
parent-first-patterns.additional 用于对特定包强制走父加载器，适合解决 Kafka、日志、连接器等重复类问题。
```

这类配置必须在用户代码类加载器创建前生效，建议放在 `$FLINK_HOME/conf/flink-conf.yaml`，或提交命令的 `-D` 参数中。不要只放在业务 `application.yaml` 中。

## 5. 使用新框架开发作业

### 5.1 新作业开发步骤

标准流程：

```text
1. 在业务模块新增作业类
2. 选择 DataStream、Flink SQL 或 StreamTable 模型
3. Java 作业添加 @AutoService(StreamParkJob.class)
4. 实现 flinkJobName()，返回稳定作业名
5. 新增 src/main/resources/stream/{jobName}/application.yaml
6. 按需新增 SQL 文件、profile properties、日志配置
7. 本地运行验证
8. 编译 job jar
9. 提交测试环境 YARN Application
10. 通过发布流程上线生产
```

### 5.2 DataStream 作业

简单 Source -> Transform -> Sink 作业，推荐继承：

```text
AbstractConfiguredSourceSinkDataStreamJob<I, O>
```

复杂多 Source、多 Sink、自定义拓扑作业，推荐继承：

```text
AbstractManualSourceSinkDataStreamJob
```

如果需要完全自定义基类，也可以直接实现 `DataStreamJob`。

Manual 模式仍然坚持“能配置就配置”。配置化连接器可以通过基类快捷方法获取：

```text
source(runtime, "sourceId", String.class)
sink(runtime, "sinkId", String.class)
sourceIds(runtime)
sinkIds(runtime)
```

不同 DataStream 作业类型装配 source 时保持统一，都使用 `runtime.env.fromSource(...)`：

```java
runtime.env.fromSource(
    source(runtime, "sourceId", String.class),
    WatermarkStrategy.noWatermarks(),
    "sourceId");
```

对于配置无法描述的连接器、特殊 Source、特殊 Sink 或复杂拓扑，开发者直接在 `handle()` 中使用 Flink 原生 API 创建和装配。

多 source / sink 可通过 `enabled` 控制是否参与本次启动：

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

作业类必须保证：

```text
flinkJobName() 与 --jobName 对应
作业类能通过 ServiceLoader 发现
所有业务参数从 runtime.parameter() 或 application.yaml 读取
不要在代码中写死生产地址、账号、Topic 等环境信息
```

### 5.3 Flink SQL 作业

纯 SQL 作业不需要 Java 作业类：

```yaml
job:
  type: flinksql
  name: mySqlJob
```

SQL 文件放在：

```text
src/main/resources/stream/{jobName}/sql/*.sql
```

每个 `.sql` 文件只放一条 SQL 语句。执行顺序按文件名排序，建议命名：

```text
001_create_source.sql
002_create_sink.sql
003_insert.sql
```

如果 SQL 文件不是给纯 SQL 作业自动执行，而是给 DataStream 或 StreamTable 作业中的某个阶段使用，可以通过任意 runtime 读取：

```java
String sql = runtime.loadSql("query.sql");
```

该方法只返回 SQL 文本，不决定执行方式。开发者可以把它交给 TableEnvironment、JDBC/MySQL 客户端、自定义 map/flatMap 函数或其他业务组件。

### 5.4 StreamTable 混合作业

当作业同时需要 DataStream API 和 Table API 时，实现：

```text
StreamTableSqlJob
```

典型场景：

```text
DataStream 做复杂解析、维表预处理或自定义状态逻辑
Table API / SQL 做关系计算、聚合、维表 join 或写入表生态
```

如果 Java Bean 字段是驼峰命名，而 SQL/View 希望暴露数据库风格的大写下划线字段，可以开启：

```yaml
app:
  table:
    view:
      field-name-conversion:
        enabled: true
```

开启后，`createTemporaryView("word_view", DataStream<WordRecord>)` 会将 `wordLength` 这类字段通过 Schema expression 暴露为 `WORD_LENGTH`。

## 6. 配置规范

每个作业必须有：

```text
stream/{jobName}/application.yaml
```

推荐结构：

```yaml
job:
  type: flinkstreaming
  name: exampleJob

flink:
  property:
    parallelism:
      default: 2
    execution:
      checkpointing:
        interval: 60000

app:
  env: prd
  owner: team-name

source:
  input:
    type: kafka
    topic: input-topic
    group:
      id: example-job

sink:
  output:
    type: kafka
    topic: output-topic
```

配置分区含义：

```text
job.*             作业元信息
flink.property.*  写入 Flink Configuration
flink.table.*     写入 TableConfig
app.*             业务参数
source.*          Source 配置
sink.*            Sink 配置
sql.*             SQL 作业参数
```

环境配置文件：

```text
src/main/resources/config/streaming-app-dev.properties
src/main/resources/config/streaming-app-prd.properties
```

通过 JVM 参数选择 profile：

```bash
-Dstreaming.profiles.active=dev
-Dstreaming.profiles.active=prd
```

## 7. 项目编译

完整编译：

```bash
mvn clean test
```

跳过测试打包：

```bash
mvn clean package -DskipTests
```

只编译示例模块及其依赖：

```bash
mvn -pl flink-example -am clean package -DskipTests
```

产物说明：

```text
flink-launcher-core/target/flink-launcher-core-1.0-SNAPSHOT.jar
  框架核心 jar

flink-example/target/flink-example-1.0-SNAPSHOT.jar
  普通业务 jar

flink-example/target/flink-example-1.0-SNAPSHOT-job.jar
  shade 后的可提交 job jar
```

发布前建议检查 job jar：

```bash
jar tf flink-example/target/flink-example-1.0-SNAPSHOT-job.jar | grep UnifiedJobMain
jar tf flink-example/target/flink-example-1.0-SNAPSHOT-job.jar | grep 'stream/kafkaWordCount/application.yaml'
```

同时检查不应包含的类：

```bash
jar tf flink-example/target/flink-example-1.0-SNAPSHOT-job.jar | grep 'org/apache/flink/runtime/entrypoint/ClusterEntrypoint.class'
jar tf flink-example/target/flink-example-1.0-SNAPSHOT-job.jar | grep 'org/apache/hadoop/conf/Configuration.class'
jar tf flink-example/target/flink-example-1.0-SNAPSHOT-job.jar | grep 'org/apache/logging/log4j/core/LoggerContext.class'
```

上述命令正常应无输出。

## 8. 本地运行

### 8.1 IDE 运行

Main class：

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

### 8.2 命令行运行

先编译：

```bash
mvn -pl flink-example -am clean package -DskipTests
```

构建 classpath：

```bash
mvn -q -pl flink-example dependency:build-classpath \
  -Dmdep.outputFile=target/classpath.txt
```

启动：

```bash
java \
  -Dstreaming.profiles.active=dev \
  -cp "flink-example/target/classes:flink-launcher-core/target/classes:$(cat flink-example/target/classpath.txt)" \
  com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain \
  --jobName kafkaWordCount
```

本地没有 Kafka 时，可以临时关闭 Kafka Source 预检：

```yaml
source:
  wordInput:
    preflight:
      enabled: false
```

本地运行通过后，至少确认：

```text
配置能加载
作业类能发现
Flink 环境能创建
Source/Sink 参数能解析
核心转换逻辑能执行
日志能输出关键生命周期信息
```

## 9. 服务器运行和测试环境提交

### 9.1 前置条件

提交机器需要具备：

```text
JDK 8
Flink 1.17.1 客户端
HADOOP_CONF_DIR 或 YARN_CONF_DIR
可访问 YARN / HDFS / Kafka / Hive / MySQL 等依赖系统
已编译完成的 job jar
```

检查命令：

```bash
java -version
flink --version
yarn application -list
```

### 9.2 YARN Application 提交

YARN Application 模式下，JobManager / TaskManager 资源、slot、队列、classloader 等
`-D` 参数必须在 Flink CLI 创建集群之前传入。业务 jar 中的 `UnifiedJobMain`
虽然可以读取 `stream/{jobName}/application.yaml`，但读取动作发生在集群启动之后，
不能反向影响本次集群资源。

如果团队希望继续把资源参数维护在作业配置文件的 `flink.property.*` 下，提交前先从 job jar
展开 Flink CLI 参数：

```bash
JOB_JAR=flink-example/target/flink-example-1.0-SNAPSHOT-job.jar
JOB_NAME=kafkaWordCount

FLINK_RUN_OPTIONS=$(
  java -cp "$JOB_JAR" \
    com.bocom.rdss.core.streaming.launcher.submit.FlinkRunOptionsPrinter \
    --jobName "$JOB_NAME"
)
```

基础命令：

```bash
flink run-application \
  -t yarn-application \
  $FLINK_RUN_OPTIONS \
  -c com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain \
  "$JOB_JAR" \
  --jobName "$JOB_NAME"
```

注意：不同 shell 对分号处理不同，`org.apache.kafka;org.apache.flink.connector.kafka` 在命令行中可能需要转义或加引号。
`FlinkRunOptionsPrinter` 会逐行输出 `-Dkey=value`，因此 `flink.property.*` 的 key 和 value 不应包含空白字符。

### 9.3 提交后检查

提交后先看：

```bash
yarn application -list
yarn logs -applicationId application_xxx
```

Flink Web UI 检查：

```text
Job 是否进入 RUNNING
并行度是否符合预期
Checkpoint 是否开启并成功
TaskManager 数量和 slot 是否符合预期
Kafka source lag 是否下降
Sink 吞吐是否正常
异常重启次数是否为 0
```

## 10. 生产部署

### 10.1 发布前检查清单

代码检查：

```text
作业名稳定，不随版本变化
没有硬编码生产地址、密码、Topic、表名
Source/Sink 参数来自 application.yaml 或 profile properties
关键业务逻辑有单元测试或本地验证记录
异常处理不会吞掉数据或无限重试
日志不打印敏感信息
```

依赖检查：

```text
Flink/Hadoop/Log4j 等集群依赖没有被打入 job jar
Kafka、Jackson、commons-cli 等依赖版本经过冲突检查
没有重复的 slf4j binding
没有引入 log4j 1.x 运行时实现
```

配置检查：

```text
parallelism.default 符合容量评估
checkpoint interval、timeout、min pause 合理
restart strategy 符合业务恢复要求
state backend 和 checkpoint storage 已确认
Kafka group.id 稳定且不会误消费其他环境数据
生产 profile 使用 prd
classloader 配置已在 Flink conf 或提交命令中生效
```

数据检查：

```text
上游 Topic / 表 / 文件路径存在
下游 Topic / 表 / 文件路径存在
权限、ACL、Kerberos、网络策略已确认
历史数据、补数、重复消费策略已确认
失败重跑的幂等性已确认
```

### 10.2 发布方式

建议发布流程：

```text
1. 从主干或发布分支构建 job jar
2. 上传到制品库或发布目录
3. 记录 git commit、jar checksum、配置版本
4. 停止旧作业或从 savepoint 停止旧作业
5. 使用新 jar 和新配置提交作业
6. 观察 RUNNING、checkpoint、lag、吞吐、错误日志
7. 发布单记录 applicationId、JobId、Flink UI 地址
```

从 savepoint 停止旧作业：

```bash
flink stop --savepointPath hdfs:///flink/savepoints <jobId>
```

从 savepoint 恢复新作业：

```bash
flink run-application \
  -t yarn-application \
  -Dexecution.savepoint.path=hdfs:///flink/savepoints/savepoint-xxx \
  -Dexecution.savepoint.ignore-unclaimed-state=false \
  -Denv.java.opts.all=-Dstreaming.profiles.active=prd \
  -c com.bocom.rdss.core.streaming.launcher.entry.UnifiedJobMain \
  /path/to/flink-example-1.0-SNAPSHOT-job.jar \
  --jobName kafkaWordCount
```

### 10.3 回滚策略

推荐保留：

```text
上一版本 job jar
上一版本 application.yaml 和 profile properties
发布前 savepoint
提交命令和运行参数
```

回滚方式：

```text
有状态作业：优先从发布前 savepoint 使用旧 jar 恢复
无状态作业：可直接停止新作业并提交旧 jar
Kafka 作业：确认 group.id、offset 和语义后再恢复
Exactly-once sink：确认事务超时、提交状态和重复写入风险
```

## 11. 运维手册

### 11.1 日常巡检

建议每日或每班巡检：

```text
YARN application 状态
Flink Job 状态
Checkpoint 成功率和耗时
Last successful checkpoint 时间
Task backpressure
Kafka consumer lag
输入输出吞吐
异常日志数量
重启次数
TM/JM CPU、内存、GC
```

### 11.2 常用命令

查看应用：

```bash
yarn application -list
yarn application -status application_xxx
```

查看日志：

```bash
yarn logs -applicationId application_xxx
```

取消作业：

```bash
flink cancel <jobId>
```

触发 savepoint：

```bash
flink savepoint <jobId> hdfs:///flink/savepoints
```

停止并触发 savepoint：

```bash
flink stop --savepointPath hdfs:///flink/savepoints <jobId>
```

### 11.3 日志定位

优先定位顺序：

```text
1. YARN Application Diagnostics
2. AM / JobManager log
3. TaskManager log
4. jobmanager.err / taskmanager.err
5. prelaunch.err
6. Flink Web UI Exceptions 页面
7. 业务 Source/Sink 外部系统日志
```

常见日志特征：

```text
Could not load entrypoint class
  job jar 中缺少 UnifiedJobMain 或 -c 配置错误

No ExecutorFactory found
  Flink runtime/client/API 被错误打入业务 jar，或创建 StreamExecutionEnvironment 方式不对

ClassCastException / LinkageError / loader constraint violation
  依赖重复或 classloader 策略不一致，重点检查 Kafka、Log4j、Jackson、Hadoop

NoSuchMethodError
  运行时版本比编译版本旧，重点检查 commons-cli、Log4j、Guava、Jackson

Config file not found
  stream/{jobName}/application.yaml 未打入 jar 或 --jobName 写错
```

## 12. 监控告警

### 12.1 Flink 指标

建议接入 Prometheus、JMX、StatsD、Datadog 或公司统一指标平台。核心指标：

```text
作业状态
  job uptime
  job restart count
  numberOfFailedCheckpoints
  lastCheckpointSize
  lastCheckpointDuration
  lastCheckpointExternalPath

吞吐延迟
  numRecordsInPerSecond
  numRecordsOutPerSecond
  currentInputWatermark
  currentOutputWatermark
  watermark lag

资源
  JVM heap / non-heap
  direct memory
  CPU load
  GC count / GC time
  network buffer usage

反压
  backPressuredTimeMsPerSecond
  busyTimeMsPerSecond
  idleTimeMsPerSecond

Kafka
  records lag
  committed offset
  current offset
  source fetch latency
```

### 12.2 告警建议

基础告警：

```text
作业非 RUNNING 持续 1 分钟
作业 10 分钟内重启次数 > 0
连续 checkpoint 失败次数 >= 3
距离上次成功 checkpoint 超过 2 个 checkpoint interval
Kafka lag 持续增长超过 15 分钟
Watermark 延迟超过业务 SLA
Task backpressure 高于阈值持续 10 分钟
JM/TM 内存使用率超过 85%
GC 时间占比持续升高
日志 ERROR 数量突增
```

业务告警：

```text
输入流量为 0 但上游应有数据
输出流量为 0 但输入正常
脏数据比例超过阈值
下游写入失败或重试次数超过阈值
端到端延迟超过 SLA
关键维表或外部服务不可用
```

### 12.3 告警处理原则

处理顺序：

```text
1. 判断是否影响数据正确性
2. 判断是否影响实时 SLA
3. 查看最近一次发布、配置变更、上游变更
4. 查看 checkpoint 和重启信息
5. 查看 Source lag 和 Sink 写入错误
6. 必要时触发 savepoint 后停止作业
7. 保留日志、applicationId、JobId、savepoint 路径用于复盘
```

## 13. Flink 1.15 升级到 1.17

### 13.1 升级范围

升级通常包含两部分：

```text
开发框架升级
  原有作业迁移到 UnifiedJobMain + --jobName + application.yaml

Flink 组件升级
  编译依赖、客户端、集群 lib、连接器、SQL planner、配置项升级到 Flink 1.17
```

### 13.2 开发框架迁移

存量 DataStream 作业迁移：

```text
1. 保留原业务 transform 逻辑
2. 新增作业类，继承 AbstractConfiguredSourceSinkDataStreamJob 或 AbstractManualSourceSinkDataStreamJob
3. 添加 @AutoService(StreamParkJob.class)
4. 将原 main 方法参数迁移到 application.yaml
5. 将原 Source/Sink 初始化迁移到 SourceFactory/SinkFactory，或保留在 handle() 中手写
6. 使用 runtime.env.streamExecutionEnvironment() 获取底层环境
7. 使用 runtime.parameter() 获取业务参数
8. 删除原作业 main 方法作为生产入口
```

存量 SQL 作业迁移：

```text
1. 将 SQL 文件放入 stream/{jobName}/sql
2. 按执行顺序增加 001、002、003 前缀
3. 配置 job.type: flinksql
4. 将 SET 参数放入 SQL 或 flink.table / flink.property
5. UDF 使用 FlinkSqlFunction SPI 或自定义 TableSqlJob 注册
```

### 13.3 Maven 依赖升级

需要统一改造：

```text
Flink 依赖版本从 1.15.x 升级到 1.17.1
Scala binary version 保持与集群一致，当前为 2.12
Flink runtime/client/API 依赖设置为 provided
连接器版本与 Flink 1.17 对齐
移除旧的 flink-connector-kafka_2.12 命名方式，使用 Flink 1.17 对应 artifact
检查 Hive、Hadoop、Jackson、Guava、Log4j、commons-cli 冲突
```

重点检查：

```bash
mvn -pl flink-example dependency:tree
mvn -pl flink-example dependency:tree -Dincludes=org.apache.flink
mvn -pl flink-example dependency:tree -Dincludes=org.apache.kafka
mvn -pl flink-example dependency:tree -Dincludes=org.apache.logging.log4j
mvn -pl flink-example dependency:tree -Dincludes=commons-cli
```

### 13.4 API 和配置变更关注点

从 1.15 升级到 1.17 时，应重点验证：

```text
Source API
  KafkaSource、FileSource 等新 Source API 的使用方式
  原 FlinkKafkaConsumer 是否需要替换或兼容保留

Sink API
  KafkaSink、FileSink、新 Sink API 的语义和提交行为
  Exactly-once 配置、事务超时、checkpoint 依赖

Checkpoint / Savepoint
  savepoint restore 参数
  allowNonRestoredState / ignore-unclaimed-state
  state schema 兼容性

SQL Planner
  SQL 语法、函数、connector options、时间属性、watermark 行为
  Hive catalog 和 table planner 依赖

配置项
  web.port 已废弃，使用 rest.port / rest.bind-port
  部分 execution、state、memory 配置名称需要核对 1.17 文档

ClassLoader
  默认 child-first
  Kafka、连接器、日志等必要时加入 parent-first-patterns.additional

日志
  避免业务 jar 携带 Log4j core/api 与 Flink 集群版本冲突
```

### 13.5 兼容性验证

每个存量作业升级前至少完成：

```text
编译通过
单元测试通过
本地 main 启动通过
测试环境 YARN Application 启动通过
从空状态启动通过
从 1.15 savepoint 或 checkpoint 恢复验证通过
输入输出数据量校验通过
乱序、延迟、脏数据、重复数据场景验证通过
失败重启和 checkpoint 恢复验证通过
```

有状态作业需要额外确认：

```text
状态名称是否稳定
算子 uid 是否稳定
序列化器是否兼容
状态 schema 是否变更
窗口、定时器、TTL 语义是否变化
```

建议所有关键算子显式设置 uid：

```java
stream
    .map(...)
    .name("parse-event")
    .uid("parse-event");
```

### 13.6 升级发布策略

推荐步骤：

```text
1. 记录原 1.15 作业版本、参数、并行度、savepoint 路径
2. 在测试环境使用 1.17 job jar 空状态启动
3. 在测试环境使用 1.15 savepoint 恢复启动
4. 做数据一致性比对
5. 生产发布前触发 1.15 savepoint
6. 使用 1.17 job jar 从 savepoint 恢复
7. 观察至少一个完整业务周期
8. 保留 1.15 jar 和 savepoint，直到确认无回滚风险
```

不建议直接做无 savepoint 的生产替换，除非作业无状态、可重复消费，且业务已经接受重复或丢失风险。

## 14. 常见问题处理

### 14.1 Application 日志很少，只有 prelaunch.err

可能原因：

```text
AM 容器还没进入 Flink 主类就失败
启动脚本、Java、classpath、权限、commons-cli、日志依赖提前报错
```

处理：

```text
查看 ResourceManager Diagnostics
查看 NodeManager container 目录下 prelaunch.err、stderr、stdout
确认 job jar 路径可访问
确认 HADOOP_CONF_DIR、JAVA_HOME、Flink 客户端版本
确认 commons-cli、Log4j 等基础依赖无冲突
```

### 14.2 No ExecutorFactory found

常见原因：

```text
业务 jar 打入了 Flink runtime/client 类
手动 new 了错误的 StreamExecutionEnvironment 子类
没有使用 Flink 注入的 execution target 上下文
```

处理：

```text
Flink 依赖改为 provided
检查 shade 排除规则
使用 StreamExecutionEnvironment.getExecutionEnvironment(configuration)
重新 clean package，避免本地旧 jar
```

### 14.3 Kafka OffsetResetStrategy LinkageError

常见原因：

```text
Kafka client 类在父 classloader 和用户代码 classloader 中各加载了一份
Kafka connector 或 kafka-clients 被重复放入 Flink lib 和 job jar
```

处理建议：

```yaml
classloader.resolve-order: child-first
classloader.parent-first-patterns.additional: org.apache.kafka;org.apache.flink.connector.kafka
```

同时检查：

```text
Flink lib 目录是否已有 kafka-clients
job jar 是否携带 kafka-clients
connector 版本是否与 Flink 1.17.1 对齐
```

### 14.4 web.port 废弃告警

现象：

```text
Config uses deprecated configuration key 'web.port' instead of proper key 'rest.port'
```

处理：

```text
将 web.port 替换为 rest.port
将 web.address / web.bind-address 类配置核对替换为 rest.address / rest.bind-address / rest.bind-port
```

## 15. 团队待确认项

以下内容建议团队补充成公司标准：

```text
生产 Flink 集群版本和补丁版本
生产 Hadoop / YARN / Hive / Kafka 版本
Flink lib 目录统一放置哪些 connector
业务 job jar 是否允许携带 connector
指标系统使用 Prometheus、JMX 还是公司平台
日志采集路径和检索平台
告警阈值和通知群
发布系统、制品库、审批流程
savepoint 存储路径和保留周期
作业命名、Topic 命名、group.id 命名规范
生产账号、权限、ACL 申请流程
故障等级和应急联系人
```

## 16. 参考文档

项目内文档：

```text
docs/developer-guide.md
docs/local_run.md
```

官方文档建议查阅：

```text
Flink 1.17 Deployment
Flink 1.17 Configuration
Flink 1.17 Debugging Classloading
Flink 1.17 Connectors
Flink 1.17 State Backends
Flink 1.17 Checkpoints and Savepoints
Flink 1.17 Metrics
```

## 17. 快速检查清单

新作业上线前：

```text
[ ] 作业类已注册 @AutoService
[ ] flinkJobName 与 --jobName 一致
[ ] application.yaml 已打入 jar
[ ] 本地 dev profile 启动成功
[ ] 测试环境 prd profile 启动成功
[ ] job jar 不包含 Flink runtime/Hadoop/Log4j runtime 冲突类
[ ] checkpoint、并行度、资源配置已确认
[ ] Kafka topic、group.id、offset 策略已确认
[ ] 监控和告警已配置
[ ] 回滚 jar 和 savepoint 已准备
```

1.15 升 1.17 前：

```text
[ ] 编译依赖已升级到 Flink 1.17.1
[ ] Flink 依赖 scope 已调整为 provided
[ ] connector 版本已对齐
[ ] 废弃配置项已替换
[ ] 状态 uid 和 savepoint 兼容性已验证
[ ] 测试环境从 savepoint 恢复成功
[ ] 数据一致性比对通过
[ ] 生产回滚方案已确认
```
