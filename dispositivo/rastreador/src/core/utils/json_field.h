// Minimal reader for flat JSON fields (no external JSON library on the device).
#pragma once

#include <Arduino.h>

#include <vector>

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

/// String value of `key` (basic escapes handled). `false` when missing or not a
/// string. Line breaks become spaces unless [keepNewlines] (certificates).
inline bool readString(const String& json, const String& key, String& out, bool keepNewlines = false) {
  int i = valueStart(json, key);
  if (i < 0 || i >= (int)json.length() || json[i] != '"') return false;
  out = "";
  for (i = i + 1; i < (int)json.length(); i++) {
    char c = json[i];
    if (c == '"') return true;
    if (c == '\\' && i + 1 < (int)json.length()) {
      char n = json[++i];
      if (n == 'n' && keepNewlines) out += '\n';
      else if (n == 'r' && keepNewlines) continue;
      else if (n == 'n' || n == 'r' || n == 't') out += ' ';
      else if (n == 'u') i += 4;  // non-ASCII escape: dropped (SMS is plain ASCII)
      else out += n;
    } else {
      out += c;
    }
  }
  return false;
}

/// Boolean value of `key`. `false` when missing.
inline bool readBool(const String& json, const String& key, bool& out) {
  int i = valueStart(json, key);
  if (i < 0) return false;
  if (json.startsWith("true", i)) out = true;
  else if (json.startsWith("false", i)) out = false;
  else return false;
  return true;
}

/// String values of `key`: a JSON list (["a","b"]) or a single string ("a").
/// `false` when missing. Non-string items are skipped.
inline bool readStringList(const String& json, const String& key, std::vector<String>& out) {
  int i = valueStart(json, key);
  if (i < 0 || i >= (int)json.length()) return false;
  out.clear();
  if (json[i] == '"') {
    String one;
    if (!readString(json, key, one)) return false;
    out.push_back(one);
    return true;
  }
  if (json[i] != '[') return false;
  String item;
  bool inString = false;
  for (i = i + 1; i < (int)json.length(); i++) {
    char c = json[i];
    if (inString) {
      if (c == '\\' && i + 1 < (int)json.length()) {
        item += json[++i];
      } else if (c == '"') {
        out.push_back(item);
        item = "";
        inString = false;
      } else {
        item += c;
      }
    } else if (c == '"') {
      inString = true;
    } else if (c == ']') {
      return true;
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
