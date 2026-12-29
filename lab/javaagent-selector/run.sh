#!/usr/bin/env bash
# Two JVMs, one OBI. Which of them load the Java agent with each javaagent.instrument value?
set -euo pipefail
IMAGE=$1
HERE=$(cd "$(dirname "$0")" && pwd)
OUT=/tmp/lab
mkdir -p "$OUT"
javac -d "$OUT" "$HERE/Lab.java"
FAILED=0

wait_for() { # <seconds> <description> <command...>
  local deadline=$((SECONDS + $1)) what=$2
  shift 2
  until "$@"; do
    if ((SECONDS > deadline)); then
      echo "TIMEOUT: $what"
      docker logs obi 2>&1 | rg -v 'docker' | rg -i 'java|attach|level=(WARN|ERROR)|instrument' | tail -60
      tail -n 20 "$OUT"/*.log
      java -version
      exit 1
    fi
    sleep 1
  done
}

has_agent() { rg -q 'A Java agent has been loaded dynamically' "$OUT/$1.log"; }
jar_open() { sudo sh -c "cat /proc/$1/maps; ls -l /proc/$1/fd" | rg 'obi-java-agent\.jar' >/dev/null; }
instrumented() {
  docker logs obi 2>&1 | rg 'instrumenting process|already instrumented executable|reusing Generic tracer' |
    rg "\bpid=$1\b" >/dev/null
}

no_jvms() { ! pgrep -f 'Lab 808' >/dev/null; }

start() { # <javaagent.instrument YAML or empty>
  docker rm -f obi >/dev/null 2>&1 || true
  pkill -f 'Lab 808' || true
  wait_for 30 "old JVMs gone" no_jvms
  rm -f "$OUT/open-late" /tmp/.java_pid*
  {
    printf 'log_level: debug\ntrace_printer: text\ndiscovery:\n  instrument:\n  - open_ports: 8081,8082\njavaagent:\n  enabled: true\n'
    printf '%s' "$1"
  } >"$OUT/obi.yaml"
  cat "$OUT/obi.yaml"
  java -cp "$OUT" Lab 8081 jvm-alpha >"$OUT/alpha.log" 2>&1 &
  ALPHA=$!
  java -cp "$OUT" Lab 8082 jvm-beta 9099 "$OUT/open-late" >"$OUT/beta.log" 2>&1 &
  BETA=$!
  docker run -d --name obi --privileged --pid=host --network=host \
    -v /sys/kernel/tracing:/sys/kernel/tracing -v /sys/fs/bpf:/sys/fs/bpf -v "$OUT/obi.yaml:/config/obi.yaml:ro" \
    "$IMAGE" --config=/config/obi.yaml >/dev/null
  wait_for 120 "alpha instrumented" instrumented "$ALPHA"
  wait_for 120 "beta instrumented" instrumented "$BETA"
}

expect() { # <name> <pid> <yes|no>
  local jvm=no jar=no
  # the JVM warns before it has the jar open
  if [[ $3 == yes ]]; then wait_for 30 "$1 agent jar" jar_open "$2"; fi
  has_agent "$1" && jvm=yes
  jar_open "$2" && jar=yes
  echo "RESULT $1 pid=$2 jvm_reports_agent=$jvm agent_jar_in_process=$jar want=$3"
  [[ $jvm == "$3" && $jar == "$3" ]] || FAILED=1
}

# OBI injects one JVM after another: give a second injection the time the first one needed.
settle() { sleep 20; }

echo "=== 1: no javaagent.instrument: every JVM"
start ''
wait_for 120 "alpha agent" has_agent alpha
wait_for 120 "beta agent" has_agent beta
expect alpha "$ALPHA" yes
expect beta "$BETA" yes

[[ ${2:-} == control ]] && exit $FAILED
echo "=== 2: by command line: only alpha"
start $'  instrument:\n  - cmd_args: "*jvm-alpha*"\n'
wait_for 120 "alpha agent" has_agent alpha
settle
expect alpha "$ALPHA" yes
expect beta "$BETA" no

echo "=== 3: by a port that opens later: only beta, after the port opens"
start $'  instrument:\n  - open_ports: 9099\n'
settle
expect alpha "$ALPHA" no
expect beta "$BETA" no
touch "$OUT/open-late"
wait_for 120 "beta agent after the late port" has_agent beta
expect alpha "$ALPHA" no
expect beta "$BETA" yes
docker logs obi 2>&1 | rg 'injecting OpenTelemetry|Java Agent loaded' || true

docker rm -f obi >/dev/null
pkill -f 'Lab 808' || true
exit $FAILED
