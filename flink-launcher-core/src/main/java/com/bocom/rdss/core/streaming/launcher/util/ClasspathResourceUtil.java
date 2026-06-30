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

package com.bocom.rdss.core.streaming.launcher.util;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Properties;

/** Utility methods for loading classpath resources with the current thread classloader. */
public final class ClasspathResourceUtil {

  private ClasspathResourceUtil() {}

  public static ClassLoader contextClassLoader(Class<?> fallbackType) {
    ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
    if (classLoader != null) {
      return classLoader;
    }
    if (fallbackType != null) {
      return fallbackType.getClassLoader();
    }
    return ClasspathResourceUtil.class.getClassLoader();
  }

  public static InputStream openRequired(
      String resourcePath, String notFoundMessage, Class<?> fallbackType) {
    String normalizedPath = normalizeResourcePath(resourcePath);
    InputStream inputStream =
        contextClassLoader(fallbackType).getResourceAsStream(normalizedPath);
    if (inputStream == null) {
      throw new IllegalArgumentException(notFoundMessage);
    }
    return inputStream;
  }

  public static String loadUtf8(String resourcePath, String displayPath, Class<?> fallbackType)
      throws IOException {
    try (InputStream inputStream =
        openRequired(
            resourcePath,
            "Classpath resource does not exist: " + displayPath,
            fallbackType)) {
      return readUtf8(inputStream);
    }
  }

  public static Properties loadProperties(
      String resourcePath, String displayPath, Class<?> fallbackType) throws IOException {
    try (InputStream inputStream =
        openRequired(
            resourcePath,
            "Classpath properties resource does not exist: " + displayPath,
            fallbackType)) {
      Properties properties = new Properties();
      properties.load(inputStream);
      return properties;
    }
  }

  public static String normalizeResourcePath(String resourcePath) {
    String normalizedPath = resourcePath == null ? "" : resourcePath.trim();
    while (normalizedPath.startsWith("/")) {
      normalizedPath = normalizedPath.substring(1);
    }
    return normalizedPath;
  }

  private static String readUtf8(InputStream inputStream) throws IOException {
    byte[] buffer = new byte[8192];
    ByteArrayOutputStream content = new ByteArrayOutputStream();
    int length;
    while ((length = inputStream.read(buffer)) >= 0) {
      content.write(buffer, 0, length);
    }
    return new String(content.toByteArray(), StandardCharsets.UTF_8);
  }
}
