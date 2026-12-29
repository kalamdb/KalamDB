#!/usr/bin/env bash
# Start the local two-account demo. No Firebase, Node server or root login in Flutter.
set -euo pipefail
cd "$(dirname "$0")"
export PATH="$PWD/../../target/debug:${ANDROID_HOME:-$HOME/Library/Android/sdk}/platform-tools:${ANDROID_HOME:-$HOME/Library/Android/sdk}/emulator:$PATH"
target=${1:-both}
case "$target" in server|ios|android|both) ;; *) echo "Usage: ./run.sh [server|ios|android|both]"; exit 2;; esac
if ! command -v kalam >/dev/null; then
  (cd ../.. && cargo build -p kalam-cli -p kalamdb-server)
fi
# Only initialize the managed local demo project.
grep -qx 'url = "http://localhost:2900"' kalam.toml || { echo "Expected the demo's local server URL."; exit 1; }
kalam up -p 2900 > /dev/null
# Pass complete SQL blocks to KalamDB, including multiline procedure bodies.
# CREATE POLICY and CREATE USER do not support IF NOT EXISTS.
apply_block() {
  local result
  if ! result=$(kalam --file /dev/stdin <<< "$1" 2>&1); then
    case "$2:$result" in
      once:*"already exists"*|once:*"Already exists:"*) return ;;
      *) echo "$result" >&2; exit 1 ;;
    esac
  fi
}
block=
mode=refresh
while IFS= read -r line; do
  if [[ $line == "-- @once "* ]]; then
    apply_block "$block" "$mode"
    block=
    mode=once
  else
    block+="$line"$'\n'
  fi
done < kalam/schema.sql
apply_block "$block" "$mode"
echo "Kalam Chat is ready on localhost:2900."
if [[ $target == server ]]; then exit 0; fi

kalam schema gen --languages dart
flutter pub get
mkdir -p build
if [[ $target == both || $target == ios ]]; then
  phone=$(xcrun simctl list devices available | awk '/iPhone.*Booted/ && !id {id=$(NF-1)} END{gsub(/[()]/,"",id);print id}')
  if [[ -z $phone ]]; then
    phone=$(xcrun simctl list devices available | awk '/iPhone.*Shutdown/ && !id {id=$(NF-1)} END{gsub(/[()]/,"",id);print id}')
    [[ -n $phone ]] || { echo 'Install an iPhone simulator in Xcode.'; exit 1; }
    xcrun simctl boot "$phone"
  fi
  open -a Simulator
  xcrun simctl bootstatus "$phone" >/dev/null
  flutter run --no-pub --no-resident -d "$phone"
fi
if [[ $target == both || $target == android ]]; then
  serial=$(adb devices | awk '/^emulator-.*device$/ && !id {id=$1} END{print id}')
  if [[ -z $serial ]]; then
    avd=$(emulator -list-avds | head -n 1)
    [[ -n $avd ]] || { echo 'Create an Android emulator with API 28 or later.'; exit 1; }
    nohup emulator -avd "$avd" >build/emulator.log 2>&1 &
    adb -e wait-for-device
    serial=$(adb -e get-serialno)
  fi
  until [[ $(adb -s "$serial" shell getprop sys.boot_completed | tr -d '\r') == 1 ]]; do sleep 1; done
  # Use a local JDK without changing Flutter's global Android settings.
  if [[ -x /usr/libexec/java_home ]] && /usr/libexec/java_home -v 21 >/dev/null 2>&1 && [[ -x android/gradlew && -f android/local.properties ]]; then
    (cd android && JAVA_HOME=$(/usr/libexec/java_home -v 21) ./gradlew :app:assembleDebug)
    adb -s "$serial" install -r build/app/outputs/flutter-apk/app-debug.apk
    adb -s "$serial" shell am start -S -n org.kalamdb.chatdemo/.MainActivity
  else
    flutter run --no-pub --no-resident -d "$serial"
  fi
fi
