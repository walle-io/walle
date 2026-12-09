#!/usr/bin/env bash
# DIAGNOSTIC ONLY (do not merge). Watches the runner host for kafka-native processes stuck in
# the image's start steps and captures where they are blocked: kernel stacks of every thread,
# user-space stacks via gdb, open files, and host pressure. Also logs host pressure every 2 s.
# usage: watch-hangs.sh <outdir>
out=$1
mkdir -p "$out"
declare -A seen
while true; do
  echo "$(date -u +%T) load=$(cut -d' ' -f1-3 /proc/loadavg) cpu=[$(head -1 /proc/pressure/cpu)] io=[$(head -1 /proc/pressure/io)] mem=[$(head -1 /proc/pressure/memory)]" >> "$out/pressure.log"
  for p in $(pgrep -f 'kafka.Kafka setup|KafkaDockerWrapper setup|/etc/kafka/docker/run'); do
    age=$(ps -o etimes= -p "$p" 2>/dev/null | tr -d ' ')
    [ -n "$age" ] && [ "$age" -ge 10 ] || continue
    args=$(tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null)
    # A long-lived `run` is normal: it execs the broker. Only `setup`, or a `run` that has not
    # exec'd yet (still bash), counts.
    case "$args" in *"kafka.Kafka setup"*|*"KafkaDockerWrapper setup"*|"bash /etc/kafka/docker/run"*) ;; *) continue ;; esac
    [ -n "${seen[$p]}" ] && continue
    seen[$p]=1
    f="$out/hang-$p-$(date -u +%H%M%S).txt"
    {
      echo "pid $p age ${age}s: $args"
      ps -o pid,ppid,stat,etimes,wchan:32,args -p "$p"
      echo "--- children"
      ps -o pid,ppid,stat,etimes,wchan:32,args --ppid "$p"
      echo "--- threads"
      ps -L -o tid,stat,wchan:32,comm -p "$p"
      echo "--- kernel stacks"
      for t in /proc/"$p"/task/*; do
        echo "tid ${t##*/} $(cat "$t/comm") $(grep State "$t/status")"
        sudo cat "$t/stack"
      done
      echo "--- open files"
      sudo ls -l "/proc/$p/fd"
      echo "--- gdb"
      sudo timeout 90 gdb -p "$p" -batch -ex 'info threads' -ex 'thread apply all bt 40' 2>&1 | tail -600
      echo "--- host"
      cat /proc/loadavg
      cat /proc/pressure/cpu /proc/pressure/io /proc/pressure/memory
      free -m
    } > "$f" 2>&1
    echo "$(date -u +%T) captured $f"
  done
  sleep 2
done
