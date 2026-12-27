#include <Arduino.h>
#include <ctype.h>
#include <stdio.h>
#include <string.h>

// USB serial protocol, version 1. All messages end with a newline.
constexpr unsigned long HEARTBEAT_MS = 1000;
constexpr unsigned long MOVEMENT_MS = 900;
constexpr unsigned long MISSING_CONFIRMATION_MS = 2000;

char line[96];
size_t lineLength = 0;
bool discardLine = false;
char activeId[33];
char activeRoute[10];
bool suppressConfirmation = false;
bool moving = false;
unsigned long movementStarted = 0;
unsigned long lastHeartbeat = 0;

bool isCommandId(const char* id) {
  if (strlen(id) != 32) return false;
  for (const char* digit = id; *digit; ++digit) {
    if (!isxdigit(static_cast<unsigned char>(*digit))) return false;
  }
  return true;
}

void report(const __FlashStringHelper* event, const char* id, const char* route) {
  Serial.print(event);
  Serial.print(' ');
  Serial.print(id);
  if (route != nullptr) {
    Serial.print(' ');
    Serial.print(route);
  }
  Serial.println();
}

void handleLine(const char* request) {
  char id[33];
  char route[10];
  char scenario[8];
  char extra;
  if (sscanf(request, "MOVE %32s %9s %7s %c", id, route, scenario, &extra) != 3) return;
  if (strncmp(request, "MOVE ", 5) != 0 || !isCommandId(id)) return;
  if (strcmp(route, "straight") != 0 && strcmp(route, "diverging") != 0) return;
  if (strcmp(scenario, "normal") != 0 && strcmp(scenario, "missing") != 0) return;
  if (moving) {
    report(F("BUSY"), id, nullptr);
    return;
  }

  strcpy(activeId, id);
  strcpy(activeRoute, route);
  suppressConfirmation = strcmp(scenario, "missing") == 0;
  movementStarted = millis();
  moving = true;
  report(F("MOVING"), activeId, activeRoute);
}

void readCommands() {
  // Limit bytes per loop so malformed input cannot starve the heartbeat timer.
  for (unsigned int i = 0; i < 256 && Serial.available() > 0; ++i) {
    const char byte = static_cast<char>(Serial.read());
    if (byte == '\n') {
      if (!discardLine) {
        line[lineLength] = '\0';
        handleLine(line);
      }
      lineLength = 0;
      discardLine = false;
    } else if (byte != '\r' && !discardLine) {
      if (lineLength < sizeof(line) - 1) line[lineLength++] = byte;
      else discardLine = true;
    }
  }
}

void setup() {
  Serial.begin(115200);
  Serial.println(F("HELLO 1"));
  lastHeartbeat = millis();
}

void loop() {
  readCommands();
  const unsigned long now = millis();
  if (now - lastHeartbeat >= HEARTBEAT_MS) {
    Serial.println(F("HEARTBEAT 1"));
    lastHeartbeat = now;
  }
  const unsigned long movementDuration = suppressConfirmation ? MISSING_CONFIRMATION_MS : MOVEMENT_MS;
  if (moving && now - movementStarted >= movementDuration) {
    moving = false;
    // In the failure scenario the controller keeps sending heartbeats.
    // The Pi detects the missing position report from its own deadline.
    if (!suppressConfirmation) report(F("CONFIRMED"), activeId, activeRoute);
  }
  delay(2);
}
