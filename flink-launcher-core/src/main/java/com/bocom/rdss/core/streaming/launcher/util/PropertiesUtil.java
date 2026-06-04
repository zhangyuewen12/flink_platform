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

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.Properties;

public final class PropertiesUtil {

  public static final String PROFILE_KEY = "streaming.profiles.active";

  private static final String DEFAULT_PROFILE = "dev";
  private static final String CONFIG_PATH_TEMPLATE = "config/streaming-app-%s.properties";

  private PropertiesUtil() {}

  public static String activeProfile() {
    String profile = System.getProperty(PROFILE_KEY, DEFAULT_PROFILE);
    if (profile == null || profile.trim().isEmpty()) {
      return DEFAULT_PROFILE;
    }
    return profile.trim();
  }

  public static Properties load() {
    return load(activeProfile());
  }

  public static Properties load(String profile) {
    String normalizedProfile = normalizeProfile(profile);
    String resourcePath = String.format(CONFIG_PATH_TEMPLATE, normalizedProfile);
    ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
    if (classLoader == null) {
      classLoader = PropertiesUtil.class.getClassLoader();
    }

    try (InputStream inputStream = classLoader.getResourceAsStream(resourcePath)) {
      if (inputStream == null) {
        throw new IllegalArgumentException(
            "Profile properties file not found: "
                + resourcePath
                + ". Please add it under src/main/resources/config or set -D"
                + PROFILE_KEY
                + "=dev.");
      }
      Properties properties = new Properties();
      properties.load(inputStream);
      return properties;
    } catch (IOException e) {
      throw new IllegalArgumentException("Failed to load profile properties: " + resourcePath, e);
    }
  }

  public static String get(String key) {
    return load().getProperty(key);
  }

  public static String get(String key, String defaultValue) {
    return load().getProperty(key, defaultValue);
  }

  public static String require(String key) {
    String value = get(key);
    if (value == null || value.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "Missing required profile property: "
              + key
              + " in "
              + String.format(CONFIG_PATH_TEMPLATE, activeProfile()));
    }
    return value.trim();
  }

  private static String normalizeProfile(String profile) {
    String normalizedProfile = Objects.toString(profile, DEFAULT_PROFILE).trim();
    if (normalizedProfile.isEmpty()) {
      return DEFAULT_PROFILE;
    }
    return normalizedProfile;
  }
}
