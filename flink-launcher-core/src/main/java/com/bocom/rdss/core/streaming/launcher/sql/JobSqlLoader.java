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

package com.bocom.rdss.core.streaming.launcher.sql;

import com.bocom.rdss.core.streaming.launcher.context.LauncherConfigurationLoader;
import com.bocom.rdss.core.streaming.launcher.runtime.JobRuntime;
import com.bocom.rdss.core.streaming.launcher.util.ClasspathResourceUtil;

import org.apache.flink.api.java.utils.ParameterTool;

import java.io.File;
import java.io.IOException;
import java.net.JarURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Loads SQL text resources from stream/{jobName}/sql without deciding how they are executed. */
public final class JobSqlLoader {

  public static final String CLASSPATH_PREFIX = "classpath:";
  public static final String DEFAULT_SQL_DIRECTORY = "sql";

  private JobSqlLoader() {}

  public static String loadJobSql(JobRuntime<?> runtime, String sqlPath) throws IOException {
    return loadJobSql(sqlPath, runtime.parameter());
  }

  public static String loadJobSql(String sqlPath, ParameterTool parameterTool) throws IOException {
    return loadSql(resolveJobSqlPath(sqlPath), parameterTool);
  }

  public static String loadSql(String sqlPath, ParameterTool parameterTool) throws IOException {
    if (sqlPath == null || sqlPath.trim().isEmpty()) {
      throw new IllegalArgumentException("SQL path must not be blank.");
    }
    String value = sqlPath.trim();
    if (value.startsWith(CLASSPATH_PREFIX)) {
      return loadClasspathSql(value.substring(CLASSPATH_PREFIX.length()), value);
    }

    String resourceDir =
        parameterTool == null
            ? null
            : parameterTool.get(LauncherConfigurationLoader.JOB_CONFIG_RESOURCE_DIR_OPTION);
    if (resourceDir == null || resourceDir.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "Missing job classpath resource directory. Please launch with --jobName.");
    }
    String resourcePath = resourceDir.trim() + "/" + value;
    return loadClasspathSql(resourcePath, resourcePath);
  }

  public static List<String> discoverJobSqlResources(JobRuntime<?> runtime) {
    return discoverJobSqlResources(runtime.parameter());
  }

  public static List<String> discoverJobSqlResources(ParameterTool parameterTool) {
    String sqlResourceDir = requiredJobSqlResourceDir(parameterTool);
    try {
      return listClasspathSqlResources(sqlResourceDir);
    } catch (IOException e) {
      throw new IllegalStateException(
          "Failed to discover SQL resources under " + sqlResourceDir, e);
    }
  }

  public static List<String> requireJobSqlResources(JobRuntime<?> runtime) {
    return requireJobSqlResources(runtime.parameter());
  }

  public static List<String> requireJobSqlResources(ParameterTool parameterTool) {
    List<String> sqlResources = discoverJobSqlResources(parameterTool);
    if (sqlResources.isEmpty()) {
      throw new IllegalArgumentException(
          "Missing SQL scripts. Please put .sql files under classpath resource directory "
              + requiredJobSqlResourceDir(parameterTool));
    }
    return sqlResources;
  }

  public static boolean hasJobSqlResources(JobRuntime<?> runtime) {
    return hasJobSqlResources(runtime.parameter());
  }

  public static boolean hasJobSqlResources(ParameterTool parameterTool) {
    return !discoverJobSqlResources(parameterTool).isEmpty();
  }

  public static boolean isSqlPath(String sqlOrPath) {
    if (sqlOrPath == null) {
      return false;
    }
    String value = sqlOrPath.trim();
    return value.startsWith(CLASSPATH_PREFIX) || (!value.contains("\n") && value.endsWith(".sql"));
  }

  public static String resolveJobSqlPath(String sqlPath) {
    if (sqlPath == null) {
      return null;
    }
    String value = sqlPath.trim();
    if (value.startsWith(CLASSPATH_PREFIX)) {
      return value;
    }
    Path rawPath = Paths.get(value);
    if (rawPath.isAbsolute() || rawPath.getParent() != null) {
      return value;
    }
    return DEFAULT_SQL_DIRECTORY + "/" + value;
  }

  static String loadClasspathSql(String resourcePath, String displayPath) throws IOException {
    return ClasspathResourceUtil.loadUtf8(resourcePath, displayPath, JobSqlLoader.class);
  }

  private static String requiredJobSqlResourceDir(ParameterTool parameterTool) {
    String resourceDir =
        parameterTool == null
            ? null
            : parameterTool.get(LauncherConfigurationLoader.JOB_CONFIG_RESOURCE_DIR_OPTION);
    if (resourceDir == null || resourceDir.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "Missing job classpath resource directory. Please launch with --jobName.");
    }
    return ClasspathResourceUtil.normalizeResourcePath(resourceDir) + "/" + DEFAULT_SQL_DIRECTORY;
  }

  private static List<String> listClasspathSqlResources(String sqlResourceDir) throws IOException {
    String normalizedDir = ClasspathResourceUtil.normalizeResourcePath(sqlResourceDir);
    ClassLoader classLoader = contextClassLoader();
    List<String> sqlResources = new ArrayList<>();
    Enumeration<URL> resources = classLoader.getResources(normalizedDir);
    while (resources.hasMoreElements()) {
      sqlResources.addAll(listClasspathSqlResources(resources.nextElement(), normalizedDir));
    }
    if (sqlResources.isEmpty()) {
      sqlResources.addAll(listSqlResourcesFromApplicationLocation(normalizedDir));
    }
    return sqlResources.stream().distinct().sorted().collect(Collectors.toList());
  }

  private static List<String> listClasspathSqlResources(URL resourceUrl, String normalizedDir)
      throws IOException {
    String protocol = resourceUrl.getProtocol();
    if ("file".equals(protocol)) {
      return listFileSqlResources(resourceUrl, normalizedDir);
    }
    if ("jar".equals(protocol)) {
      return listJarSqlResources(resourceUrl, normalizedDir);
    }
    return Collections.emptyList();
  }

  private static List<String> listFileSqlResources(URL resourceUrl, String normalizedDir)
      throws IOException {
    try {
      Path sqlDirectory = Paths.get(resourceUrl.toURI());
      if (!Files.isDirectory(sqlDirectory)) {
        return Collections.emptyList();
      }
      try (Stream<Path> files = Files.list(sqlDirectory)) {
        return files
            .filter(Files::isRegularFile)
            .map(Path::getFileName)
            .map(Path::toString)
            .filter(JobSqlLoader::isSqlFileName)
            .map(fileName -> normalizedDir + "/" + fileName)
            .sorted()
            .collect(Collectors.toList());
      }
    } catch (URISyntaxException e) {
      throw new IOException("Invalid SQL resource directory URL: " + resourceUrl, e);
    }
  }

  private static List<String> listJarSqlResources(URL resourceUrl, String normalizedDir)
      throws IOException {
    JarURLConnection connection = (JarURLConnection) resourceUrl.openConnection();
    try (JarFile jarFile = connection.getJarFile()) {
      return listJarSqlResources(jarFile, normalizedDir);
    }
  }

  private static List<String> listJarSqlResources(JarFile jarFile, String normalizedDir) {
    String prefix = normalizedDir.endsWith("/") ? normalizedDir : normalizedDir + "/";
    List<String> resources = new ArrayList<>();
    Enumeration<JarEntry> entries = jarFile.entries();
    while (entries.hasMoreElements()) {
      JarEntry entry = entries.nextElement();
      String entryName = entry.getName();
      if (!entry.isDirectory()
          && entryName.startsWith(prefix)
          && entryName.indexOf('/', prefix.length()) < 0
          && isSqlFileName(entryName)) {
        resources.add(entryName);
      }
    }
    Collections.sort(resources);
    return resources;
  }

  private static List<String> listSqlResourcesFromApplicationLocation(String normalizedDir)
      throws IOException {
    String applicationResource =
        normalizedDir.substring(0, normalizedDir.length() - DEFAULT_SQL_DIRECTORY.length())
            + "application.yaml";
    URL applicationUrl = contextClassLoader().getResource(applicationResource);
    if (applicationUrl == null) {
      return Collections.emptyList();
    }
    if ("file".equals(applicationUrl.getProtocol())) {
      return listFileSqlResourcesFromApplication(applicationUrl, normalizedDir);
    }
    if ("jar".equals(applicationUrl.getProtocol())) {
      return listJarSqlResourcesFromApplication(applicationUrl, normalizedDir);
    }
    return Collections.emptyList();
  }

  private static List<String> listFileSqlResourcesFromApplication(
      URL applicationUrl, String normalizedDir) throws IOException {
    try {
      URI applicationUri = applicationUrl.toURI();
      File applicationFile = new File(applicationUri);
      File sqlDirectory = new File(applicationFile.getParentFile(), DEFAULT_SQL_DIRECTORY);
      return listFileSqlResources(sqlDirectory.toURI().toURL(), normalizedDir);
    } catch (URISyntaxException e) {
      throw new IOException("Invalid application resource URL: " + applicationUrl, e);
    }
  }

  private static List<String> listJarSqlResourcesFromApplication(
      URL applicationUrl, String normalizedDir) throws IOException {
    JarURLConnection connection = (JarURLConnection) applicationUrl.openConnection();
    try (JarFile jarFile = connection.getJarFile()) {
      return listJarSqlResources(jarFile, normalizedDir);
    }
  }

  private static boolean isSqlFileName(String fileName) {
    return fileName != null && fileName.toLowerCase().endsWith(".sql");
  }

  private static ClassLoader contextClassLoader() {
    return ClasspathResourceUtil.contextClassLoader(JobSqlLoader.class);
  }
}
