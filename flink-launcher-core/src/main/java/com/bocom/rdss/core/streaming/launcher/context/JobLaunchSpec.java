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

package com.bocom.rdss.core.streaming.launcher.context;

import com.bocom.rdss.core.streaming.launcher.api.JobType;

/** Launch metadata resolved from application.yaml before creating the Flink runtime context. */
public final class JobLaunchSpec {

  private final String jobName;
  private final JobType jobType;

  JobLaunchSpec(String jobName, JobType jobType) {
    this.jobName = jobName;
    this.jobType = jobType;
  }

  public String jobName() {
    return jobName;
  }

  public JobType jobType() {
    return jobType;
  }
}
