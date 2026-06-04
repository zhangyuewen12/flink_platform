/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.bocom.rdss.core.streaming.launcher.api;

public interface StreamParkJob {

  /**
   * 返回 DataStream / StreamTable 作业发现名。
   *
   * <p>统一入口会先根据 {@code --jobName} 读取配置，再按配置里的 job.type 决定启动方式。只有 DataStream / StreamTable 这类需要用户
   * Java 入口类的作业，才会通过 SPI 拿到实现类，并根据这里的返回值和 {@code --jobName} 做匹配。
   *
   * <p>FlinkSQL 作业不依赖这个名字查找入口类，而是按 job.type 统一使用框架内置 SQL 执行器；实际运行时作业名始终来自 {@code --jobName}。
   *
   * <p>默认返回 Java 类全名，业务作业可以覆盖成更稳定的业务名。为了支持自动发现，作业实现类需要通过 {@code @AutoService(StreamParkJob.class)}
   * 生成 SPI 文件。
   */
  default String flinkJobName() {
    return this.getClass().getName();
  }

  JobType jobType();
}
