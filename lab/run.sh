#!/usr/bin/env bash
# Load stand of the Pyroscope v2 read path. run.sh up | load <min> <pods> <samples> | case <name> <streams|default> <image>
set -u
cd "$(dirname "$0")"
QB=${QB:-4} MEM=${MEM:-2048} GOMEM=${GOMEM:-1290} CPUS=${CPUS:-2} IMG=${IMG:-grafana/pyroscope:2.1.0}
A="-self-profiling.disable-push=true -architecture.storage=v2 -storage.backend=filesystem -storage.filesystem.dir=/shared -metastore.address=core:9095 -log.level=warn -memberlist.join=core"
up(){ docker network create py >/dev/null; docker volume create pyshared >/dev/null; docker run --rm -v pyshared:/shared alpine:3.20 chmod 777 /shared
  docker run -d --name core --hostname core --network py -v pyshared:/shared grafana/pyroscope:2.1.0 -target=distributor,segment-writer,metastore $A -query-backend.address=dns:///qb:9095 -distributor.ingestion-rate-limit-mb=200 -distributor.ingestion-burst-size-mb=400 -metastore.raft.dir=/tmp/raft -metastore.data-dir=/tmp/md -metastore.raft.bind-address=core:9099 -metastore.raft.advertise-address=core:9099 -metastore.raft.server-id=core:9099 -metastore.raft.bootstrap-peers=core:9099/core:9099 >/dev/null
  wait_ready core; }
ip(){ docker inspect -f '{{.NetworkSettings.Networks.py.IPAddress}}' "$1"; }
wait_ready(){ for i in $(seq 120); do curl -fsS -m 2 "http://$(ip $1):4040/ready" >/dev/null 2>&1 && return 0; sleep 1; done; echo "NOT READY $1"; docker logs --tail 20 "$1"; return 1; }
backends(){ # name-prefix alias address count mem gomem image extra
  for i in $(seq 0 $(($4-1))); do docker run -d --restart always --name $1$i --network py --network-alias $2 --cpus $CPUS -m ${5}m --memory-swap ${5}m -e GOMAXPROCS=${GMP:-2} -e GOMEMLIMIT=${6}MiB -v pyshared:/shared $7 -target=query-backend $A -query-backend.address=dns:///$3:9095 $8 >/dev/null; done; }
sample(){ # one line per second: total cpu cores, inflight per backend, peak MiB
  prev=0; tp=$(date +%s%N); while :; do
    tot=0; inf=""; mem=""; for n in $(docker ps --filter name=qb --filter name=mg --format '{{.Names}}' | sort); do
      id=$(docker inspect -f '{{.Id}}' $n 2>/dev/null) || continue; d=/sys/fs/cgroup/system.slice/docker-$id.scope
      u=$(awk '/usage_usec/{print $2}' $d/cpu.stat 2>/dev/null || echo 0); tot=$((tot+u)); mem="$mem $n=$(( $(cat $d/memory.current 2>/dev/null || echo 0)/1048576 ))"
      f=$(curl -fsS -m 1 http://$(ip $n):4040/metrics 2>/dev/null | awk '/^pyroscope_inflight_requests.*QueryBackend/{s+=$2} END{print s+0}'); inf="$inf $f"; done
    t=$(date +%s%N); echo "$(date +%s) $(( (tot-prev)*1000/((t-tp)/1000000+1) ))m |$inf |$mem"; prev=$tot; tp=$t; sleep 0.5; done; }
case $1 in
up) up ;;
load) docker run --rm --network py -v "$PWD/gen/gen:/g:ro" alpine:3.20 /g push http://core:4040 $3 $2 $4; docker exec core sh -c true; docker run --rm -v pyshared:/shared alpine:3.20 sh -c 'echo blocks: $(find /shared -name "*.bin" | wc -l) MiB: $(du -sm /shared | cut -f1)' ;;
case) name=$2 S=$3 I=$4; X=""; [ $S != default ] && X="-server.grpc-max-concurrent-streams=$S"; X="$X ${EXTRA:-}"
  docker rm -f $(docker ps -aq --filter name=qb --filter name=mg --filter name=fe) >/dev/null 2>&1
  backends qb qb qb $QB $MEM $GOMEM $I "$X"; TO=qb
  if [ "${MERGE:-0}" != 0 ]; then backends mg mg qb $MERGE 512 400 $I "$X"; TO=mg; fi
  for i in 0 1; do docker run -d --restart always --name fe$i --network py --network-alias fe --cpus 0.5 -m 512m -e GOMAXPROCS=1 -e GOMEMLIMIT=360MiB -v pyshared:/shared $I -target=query-frontend $A -query-backend.address=dns:///$TO:9095 >/dev/null; done
  for n in $(docker ps --filter name=qb --filter name=mg --filter name=fe --format '{{.Names}}'); do wait_ready $n; done
  G="docker run --rm --network py -v $PWD/gen/gen:/g:ro alpine:3.20 /g"
  now=$(date +%s); F=$(cat t0); T=$(cat t1)
  echo "=== $name streams=$S backends=${QB}x${MEM}MiB merge=${MERGE:-0} image=$I extra=${EXTRA:-}"
  $G query http://fe:4040 1 1 60 '{service_name="service-a"}' $((T-20)) $T >/dev/null
  for par in ${ALONE:-1 3}; do # heavy queries alone: a pod that waits for nothing but streams burns no CPU
    sample > s.txt & SP=$!; $G query http://fe:4040 $par 4 60 '{service_name="service-a"}' $F $T > heavy.txt; kill $SP 2>/dev/null; wait $SP 2>/dev/null
    echo "  ALONE $par: $(grep -o 'p50=.*' heavy.txt | sed -E 's/"code".*//' | cut -c1-90) $(grep -o '200:[0-9]*' heavy.txt) $(awk '{c=$2+0; split($0,p,"|"); n=split(p[2],f," "); s=0; for(i=1;i<=n;i++)s+=f[i]; if(s>0){b++; if(c<400)idle++} k=split(p[3],g," "); for(i=1;i<=k;i++){split(g[i],h,"="); if(h[2]>pm)pm=h[2]}} END{printf "busy_samples=%d idle_while_inflight(cpu<0.4)=%d max_mem=%dMiB",b,idle,pm}' s.txt)"
  done
  for par in ${PARS:-20}; do
    before=$(docker inspect -f '{{.RestartCount}}' $(docker ps -aq --filter name=qb --filter name=mg --filter name=fe) | paste -sd+ | bc)
    sample > s.txt & SP=$!
    $G query http://fe:4040 $par 3 60 '{service_name="service-a"}' $F $T > heavy.txt & H=$!
    $G query http://fe:4040 2 40 60 '{service_name="service-a"}' $((T-20)) $T > light.txt & L=$!
    wait $H $L; kill $SP 2>/dev/null; wait $SP 2>/dev/null
    after=$(docker inspect -f '{{.RestartCount}}' $(docker ps -aq --filter name=qb --filter name=mg --filter name=fe) | paste -sd+ | bc)
    echo "  -- $par heavy at once: restarts=$((after-before)) $(awk '{c=$2+0; split($0,p,"|"); n=split(p[2],f," "); s=0; for(i=1;i<=n;i++){s+=f[i]; if(f[i]>m)m=f[i]} if(s>2 && c<150) st++; k=split(p[3],g," "); for(i=1;i<=k;i++){split(g[i],h,"="); if(h[2]>pm)pm=h[2]} t++} END{printf "samples=%d stalled(inflight>2,cpu<0.15)=%d max_inflight=%d max_mem=%dMiB",t,st,m,pm}' s.txt)"
    sed 's/^/     heavy /' heavy.txt; sed 's/^/     light /' light.txt
  done
  n=$(docker ps --filter name=qb0 --format '{{.Names}}'); p=$(docker inspect -f '{{.State.Pid}}' $n); echo "  connections to $n:9095 established: $(sudo cat /proc/$p/net/tcp /proc/$p/net/tcp6 | awk '$4=="01" && $2 ~ /:2387$/' | wc -l)" ;;
esac
