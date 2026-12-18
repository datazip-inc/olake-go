#!/usr/bin/env bash
# Usage: perf-sampler.sh <out_dir> [interval_seconds]
#
# Records the runner's resource usage every interval until it is killed, so a slow performance run
# can be traced to the runner (CPU, steal, memory, network, the VPN process) or the runner ruled out.
# Writes three files into out_dir:
#   system.csv        one row per sample: CPU split, memory, load, network and VPN tunnel throughput
#   processes.log     the busiest processes per sample (catches a single-threaded openvpn at 100%)
#   docker_stats.log  CPU and memory of the olake container per sample
set -u

out="$1"
interval="${2:-5}"
mkdir -p "$out"
csv="$out/system.csv"
echo "time,load1,cpu_user_pct,cpu_sys_pct,cpu_iowait_pct,cpu_steal_pct,cpu_idle_pct,mem_used_mb,mem_available_mb,net_rx_mbps,net_tx_mbps,tun_rx_mbps,tun_tx_mbps" > "$csv"

# read_cpu prints the cumulative jiffies: user+nice, system, iowait, steal, idle, total.
read_cpu() {
  awk '/^cpu /{print $2+$3, $4, $6, $9, $5, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat
}

# read_net prints the cumulative bytes: received and sent on the physical interfaces, then on tun0.
read_net() {
  awk 'NR>2 {
    sub(":", " ")
    if ($1 == "tun0") { trx = $2; ttx = $10 }
    else if ($1 != "lo" && $1 !~ /^(docker|veth|br-)/) { rx += $2; tx += $10 }
  } END { print rx+0, tx+0, trx+0, ttx+0 }' /proc/net/dev
}

# rate prints the delta of a counter per second, scaled by factor (8/1e6 turns bytes into Mbit/s).
rate() {
  awk -v now="$1" -v before="$2" -v seconds="$3" -v factor="$4" 'BEGIN { printf "%.2f", (now-before)*factor/seconds }'
}

read -r -a prev_cpu <<< "$(read_cpu)"
read -r -a prev_net <<< "$(read_net)"
prev_time=$(date +%s.%N)

while sleep "$interval"; do
  read -r -a cpu <<< "$(read_cpu)"
  read -r -a net <<< "$(read_net)"
  now=$(date +%s.%N)
  stamp=$(date -u +%FT%TZ)
  seconds=$(awk -v a="$now" -v b="$prev_time" 'BEGIN { print a-b }')
  total=$(( cpu[5] - prev_cpu[5] ))
  [ "$total" -le 0 ] && total=1

  cpu_cols=""
  for i in 0 1 2 3 4; do
    cpu_cols+=",$(rate "${cpu[$i]}" "${prev_cpu[$i]}" "$total" 100)"
  done
  mem=$(awk '/^MemTotal/ {t=$2} /^MemAvailable/ {a=$2} END { printf "%d,%d", (t-a)/1024, a/1024 }' /proc/meminfo)
  net_cols=""
  for i in 0 1 2 3; do
    net_cols+=",$(rate "${net[$i]}" "${prev_net[$i]}" "$seconds" 0.000008)"
  done
  echo "${stamp},$(cut -d' ' -f1 /proc/loadavg)${cpu_cols},${mem}${net_cols}" >> "$csv"

  # The second top frame holds CPU usage over its 1s delay; the first is averaged since process start.
  { echo "== $stamp"; top -b -n2 -d1 -o %CPU | awk '/^top -/ {frame++} frame == 2' | sed -n '7,16p'; } >> "$out/processes.log"
  docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' 2>/dev/null \
    | sed "s/^/$stamp /" >> "$out/docker_stats.log"

  prev_cpu=("${cpu[@]}")
  prev_net=("${net[@]}")
  prev_time=$now
done
