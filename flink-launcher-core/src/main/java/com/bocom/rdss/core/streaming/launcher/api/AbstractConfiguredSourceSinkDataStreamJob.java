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

/**
 * Base class for DataStream jobs whose source and sink are both created from application.yaml.
 */
public abstract class AbstractConfiguredSourceSinkDataStreamJob<IN, OUT>
    implements SimpleDataStreamJob<IN, OUT> {

  @Override
  @SuppressWarnings("unchecked")
  public Class<IN> inputType() {
    return (Class<IN>) String.class;
  }

  @Override
  @SuppressWarnings("unchecked")
  public Class<OUT> outputType() {
    return (Class<OUT>) String.class;
  }
}
