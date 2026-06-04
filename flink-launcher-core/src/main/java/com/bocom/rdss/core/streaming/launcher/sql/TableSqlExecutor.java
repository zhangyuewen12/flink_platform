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
import com.bocom.rdss.core.streaming.launcher.runtime.StreamTableSqlJobRuntime;
import com.bocom.rdss.core.streaming.launcher.runtime.TableSqlJobRuntime;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableResult;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.JarURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Loads sorted job SQL resources and executes them against Table or StreamTable runtimes. */
public final class TableSqlExecutor {

  public static final String CLASSPATH_PREFIX = "classpath:";
  public static final String DEFAULT_SQL_DIRECTORY = "sql";

  private TableSqlExecutor() {}

  public static int executeDiscoveredSql(TableSqlJobRuntime runtime) throws IOException {
    return executeSqlPath(
        runtime.parameter(),
        new SqlExecutionContext() {
          @Override
          public TableConfig tableConfig() {
            return runtime.context().tableConfig();
          }

          @Override
          public TableResult executeSql(String statement) {
            return runtime.context().executeSql(statement);
          }

          @Override
          public StatementSet createStatementSet() {
            return runtime.context().createStatementSet();
          }
        });
  }

  public static int executeDiscoveredSql(StreamTableSqlJobRuntime runtime) throws IOException {
    return executeSqlPath(
        runtime.parameter(),
        new SqlExecutionContext() {
          @Override
          public TableConfig tableConfig() {
            return runtime.context().tableConfig();
          }

          @Override
          public TableResult executeSql(String statement) {
            return runtime.context().executeSql(statement);
          }

          @Override
          public StatementSet createStatementSet() {
            return runtime.context().createStatementSet();
          }
        });
  }

  static int executeSqlPath(ParameterTool parameterTool, SqlExecutionContext context)
      throws IOException {
    int statementCount = 0;
    for (String sqlResource : discoverJobSqlResources(parameterTool)) {
      statementCount += executeSql(loadClasspathSql(sqlResource, sqlResource), context);
    }
    return statementCount;
  }

  static int executeSql(String sql, SqlExecutionContext context) {
    List<String> statements = splitStatements(sql);
    if (statements.isEmpty()) {
      return 0;
    }

    StatementSet statementSet = null;
    boolean hasStatementSetInsert = false;
    int statementCount = 0;
    for (String statement : statements) {
      if (applySetCommand(context, statement)) {
        statementCount++;
        continue;
      }
      if (isInsertStatement(statement)) {
        if (statementSet == null) {
          statementSet = context.createStatementSet();
        }
        statementSet.addInsertSql(statement);
        hasStatementSetInsert = true;
      } else {
        context.executeSql(statement);
      }
      statementCount++;
    }

    if (hasStatementSetInsert) {
      statementSet.execute();
    }
    return statementCount;
  }

  public static boolean hasJobSqlResources(ParameterTool parameterTool) {
    return !discoverJobSqlResources(parameterTool).isEmpty();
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

  public static boolean isSqlPath(String sqlOrPath) {
    if (sqlOrPath == null) {
      return false;
    }
    String value = sqlOrPath.trim();
    return value.startsWith(CLASSPATH_PREFIX) || (!value.contains("\n") && value.endsWith(".sql"));
  }

  public static String loadSql(String sqlPath, ParameterTool parameterTool) throws IOException {
    if (sqlPath.startsWith(CLASSPATH_PREFIX)) {
      return loadClasspathSql(sqlPath.substring(CLASSPATH_PREFIX.length()), sqlPath);
    }

    String resourceDir =
        parameterTool == null
            ? null
            : parameterTool.get(LauncherConfigurationLoader.JOB_CONFIG_RESOURCE_DIR_OPTION);
    if (resourceDir == null || resourceDir.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "Missing job classpath resource directory. Please launch with --jobName.");
    }
    String resourcePath = resourceDir.trim() + "/" + sqlPath;
    return loadClasspathSql(resourcePath, resourcePath);
  }

  public static String loadJobSql(String sqlPath, ParameterTool parameterTool) throws IOException {
    return loadSql(resolveJobSqlPath(sqlPath), parameterTool);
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

  public static List<String> discoverJobSqlResources(ParameterTool parameterTool) {
    String sqlResourceDir = requiredJobSqlResourceDir(parameterTool);
    try {
      return listClasspathSqlResources(sqlResourceDir);
    } catch (IOException e) {
      throw new IllegalStateException(
          "Failed to discover SQL resources under " + sqlResourceDir, e);
    }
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
    return normalizeClasspathResourcePath(resourceDir) + "/" + DEFAULT_SQL_DIRECTORY;
  }

  private static List<String> listClasspathSqlResources(String sqlResourceDir) throws IOException {
    String normalizedDir = normalizeClasspathResourcePath(sqlResourceDir);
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
            .filter(TableSqlExecutor::isSqlFileName)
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

  private static String loadClasspathSql(String resourcePath, String displayPath)
      throws IOException {
    String normalizedPath = normalizeClasspathResourcePath(resourcePath);
    try (InputStream inputStream = contextClassLoader().getResourceAsStream(normalizedPath)) {
      if (inputStream == null) {
        throw new IllegalArgumentException("SQL classpath resource does not exist: " + displayPath);
      }
      return readAll(inputStream);
    }
  }

  private static String normalizeClasspathResourcePath(String resourcePath) {
    String normalizedPath = resourcePath == null ? "" : resourcePath.trim();
    while (normalizedPath.startsWith("/")) {
      normalizedPath = normalizedPath.substring(1);
    }
    return normalizedPath;
  }

  private static ClassLoader contextClassLoader() {
    ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
    if (classLoader == null) {
      classLoader = TableSqlExecutor.class.getClassLoader();
    }
    return classLoader;
  }

  private static String readAll(InputStream inputStream) throws IOException {
    byte[] buffer = new byte[8192];
    ByteArrayOutputStream content = new ByteArrayOutputStream();
    int length;
    while ((length = inputStream.read(buffer)) >= 0) {
      content.write(buffer, 0, length);
    }
    return new String(content.toByteArray(), StandardCharsets.UTF_8);
  }

  static List<String> splitStatements(String content) {
    List<String> statements = new ArrayList<>();
    StringBuilder current = new StringBuilder();
    boolean inSingleQuote = false;
    boolean inDoubleQuote = false;
    boolean inLineComment = false;
    boolean inBlockComment = false;

    for (int index = 0; index < content.length(); index++) {
      char currentChar = content.charAt(index);
      char nextChar = index + 1 < content.length() ? content.charAt(index + 1) : '\0';

      if (inLineComment) {
        if (currentChar == '\n') {
          inLineComment = false;
        }
        continue;
      }

      if (inBlockComment) {
        if (currentChar == '*' && nextChar == '/') {
          inBlockComment = false;
          index++;
        }
        continue;
      }

      if (!inSingleQuote && !inDoubleQuote) {
        if (currentChar == '-' && nextChar == '-') {
          inLineComment = true;
          index++;
          continue;
        }
        if (currentChar == '/' && nextChar == '*') {
          inBlockComment = true;
          index++;
          continue;
        }
      }

      if (currentChar == '\'' && !inDoubleQuote) {
        current.append(currentChar);
        if (inSingleQuote && nextChar == '\'') {
          current.append(nextChar);
          index++;
        } else {
          inSingleQuote = !inSingleQuote;
        }
        continue;
      }

      if (currentChar == '"' && !inSingleQuote) {
        current.append(currentChar);
        if (inDoubleQuote && nextChar == '"') {
          current.append(nextChar);
          index++;
        } else {
          inDoubleQuote = !inDoubleQuote;
        }
        continue;
      }

      if (currentChar == ';' && !inSingleQuote && !inDoubleQuote) {
        appendStatement(statements, current);
        continue;
      }

      current.append(currentChar);
    }

    appendStatement(statements, current);
    return statements;
  }

  private static void appendStatement(List<String> statements, StringBuilder current) {
    String statement = current.toString().trim();
    if (!statement.isEmpty()) {
      statements.add(statement);
    }
    current.setLength(0);
  }

  private static boolean applySetCommand(SqlExecutionContext context, String statement) {
    Matcher matcher = SET_STATEMENT_PATTERN.matcher(statement);
    if (!matcher.matches()) {
      return false;
    }
    context
        .tableConfig()
        .getConfiguration()
        .setString(unquote(matcher.group(1)), unquote(matcher.group(2)));
    return true;
  }

  private static boolean isInsertStatement(String statement) {
    return INSERT_STATEMENT_PATTERN.matcher(statement).matches();
  }

  private static String unquote(String value) {
    String trimmed = value.trim();
    if (trimmed.length() >= 2) {
      char first = trimmed.charAt(0);
      char last = trimmed.charAt(trimmed.length() - 1);
      if ((first == '\'' && last == '\'') || (first == '"' && last == '"')) {
        return trimmed.substring(1, trimmed.length() - 1);
      }
    }
    return trimmed;
  }

  private static final Pattern SET_STATEMENT_PATTERN =
      Pattern.compile("(?is)^SET\\s+(.+?)\\s*=\\s*(.+)$");

  private static final Pattern INSERT_STATEMENT_PATTERN =
      Pattern.compile("(?is)^\\s*INSERT\\s+(INTO|OVERWRITE)\\b.*$");

  interface SqlExecutionContext {

    TableConfig tableConfig();

    TableResult executeSql(String statement);

    StatementSet createStatementSet();
  }
}
