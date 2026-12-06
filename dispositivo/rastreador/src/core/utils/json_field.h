// Minimal reader for flat JSON fields (no external JSON library on the device).
#pragma once

#include <Arduino.h>

namespace json {

/// Index right after `"key":` (spaces skipped), or -1.
inline int valueStart(const String& json, const String& key) {
  int k = json.indexOf("\"" + key + "\"");
  if (k < 0) return -1;
  int colon = json.indexOf(':', k + key.length() + 2);
  if (colon < 0) return -1;
  int i = colon + 1;
  while (i < (int)json.length() && (json[i] == ' ' || json[i] == '\t' || json[i] == '\n' || json[i] == '\r')) i++;
  return i;
}

/// String value of `key` (basic escapes handled). `false` when missing or not a string.
inline bool readString(const String& json, const String& key, String& out) {
  int i = valueStart(json, key);
  if (i < 0 || i >= (int)json.length() || json[i] != '"') return false;
  out = "";
  for (i = i + 1; i < (int)json.length(); i++) {
    char c = json[i];
    if (c == '"') return true;
    if (c == '\\' && i + 1 < (int)json.length()) {
      char n = json[++i];
      if (n == 'n' || n == 'r' || n == 't') out += ' ';
      else if (n == 'u') i += 4;  // non-ASCII escape: dropped (SMS is plain ASCII)
      else out += n;
    } else {
      out += c;
    }
  }
  return false;
}

/// Numeric value of `key`. `false` when missing, null or not a number.
inline bool readNumber(const String& json, const String& key, double& out) {
  int i = valueStart(json, key);
  if (i < 0 || i >= (int)json.length()) return false;
  int end = i;
  while (end < (int)json.length() && (isdigit(json[end]) || json[end] == '-' || json[end] == '+' || json[end] == '.' ||
                                       json[end] == 'e' || json[end] == 'E')) {
    end++;
  }
  if (end == i) return false;
  out = json.substring(i, end).toDouble();
  return true;
}

}  // namespace json
