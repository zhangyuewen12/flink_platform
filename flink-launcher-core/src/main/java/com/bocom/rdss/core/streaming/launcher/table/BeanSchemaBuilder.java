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

package com.bocom.rdss.core.streaming.launcher.table;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.api.Schema;

import java.beans.IntrospectionException;
import java.beans.Introspector;
import java.beans.PropertyDescriptor;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/** Builds Table schemas for Java beans while exposing database-style column names. */
public final class BeanSchemaBuilder {

  private BeanSchemaBuilder() {}

  public static Optional<Schema> upperSnakeSchema(TypeInformation<?> typeInformation) {
    if (typeInformation == null || !isBeanType(typeInformation.getTypeClass())) {
      return Optional.empty();
    }

    Map<String, String> fields = beanFields(typeInformation.getTypeClass());
    if (fields.isEmpty()) {
      return Optional.empty();
    }

    Schema.Builder builder = Schema.newBuilder();
    for (Map.Entry<String, String> field : fields.entrySet()) {
      builder.columnByExpression(field.getValue(), quotedIdentifier(field.getKey()));
    }
    return Optional.of(builder.build());
  }

  public static String toUpperSnake(String name) {
    if (name == null || name.trim().isEmpty()) {
      return name;
    }
    String value = name.trim();
    StringBuilder converted = new StringBuilder(value.length() + 8);
    char previous = '\0';
    for (int index = 0; index < value.length(); index++) {
      char current = value.charAt(index);
      char next = index + 1 < value.length() ? value.charAt(index + 1) : '\0';
      if (index > 0
          && current != '_'
          && previous != '_'
          && (Character.isUpperCase(current) && Character.isLowerCase(previous)
              || Character.isUpperCase(current)
                  && Character.isUpperCase(previous)
                  && Character.isLowerCase(next)
              || Character.isDigit(current) && !Character.isDigit(previous)
              || !Character.isDigit(current) && Character.isDigit(previous))) {
        converted.append('_');
      }
      converted.append(Character.toUpperCase(current));
      previous = current;
    }
    return converted.toString();
  }

  private static Map<String, String> beanFields(Class<?> type) {
    Map<String, String> fields = new LinkedHashMap<>();
    addDeclaredFields(type, fields);
    addBeanProperties(type, fields);
    return fields;
  }

  private static void addDeclaredFields(Class<?> type, Map<String, String> fields) {
    Class<?> current = type;
    while (current != null && current != Object.class) {
      Field[] declaredFields = current.getDeclaredFields();
      for (Field field : declaredFields) {
        int modifiers = field.getModifiers();
        if (Modifier.isStatic(modifiers) || Modifier.isTransient(modifiers)) {
          continue;
        }
        fields.putIfAbsent(field.getName(), toUpperSnake(field.getName()));
      }
      current = current.getSuperclass();
    }
  }

  private static void addBeanProperties(Class<?> type, Map<String, String> fields) {
    try {
      for (PropertyDescriptor descriptor :
          Introspector.getBeanInfo(type, Object.class).getPropertyDescriptors()) {
        if (descriptor.getReadMethod() == null) {
          continue;
        }
        String propertyName = descriptor.getName();
        fields.putIfAbsent(propertyName, toUpperSnake(propertyName));
      }
    } catch (IntrospectionException e) {
      throw new IllegalArgumentException("Failed to inspect bean fields for " + type.getName(), e);
    }
  }

  private static boolean isBeanType(Class<?> type) {
    if (type == null || type.isPrimitive() || type.isArray() || type.isEnum()) {
      return false;
    }
    Package typePackage = type.getPackage();
    String packageName = typePackage == null ? "" : typePackage.getName();
    return !packageName.startsWith("java.")
        && !packageName.startsWith("javax.")
        && !packageName.startsWith("scala.")
        && !packageName.startsWith("org.apache.flink.");
  }

  private static String quotedIdentifier(String name) {
    return "`" + name.replace("`", "``") + "`";
  }
}
