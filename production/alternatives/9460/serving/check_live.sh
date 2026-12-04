#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
head=${RIDE_WORKSPACE_POD:?set the owned head pod from runtime evidence}
gcs=${RIDE_GCS:?set the private GCS from runtime evidence}
[[ $head =~ ^ray-admin-myc-ride-prod-260-head-[a-z0-9]+$ ]]
[[ $gcs =~ ^[0-9.]+:18379$ ]]
root=/workspace/home/ride-production-260
remote() {
    ssh -o LogLevel=ERROR -o BatchMode=yes npc-tohk-209 "kubectl -n coder-workspaces exec $head -c ray-head -- $root/venv/bin/python $root/serving/job.py $1 --gcs $gcs"
}
for ((i=0;i<240;i++)); do
    status=$(remote status)
    printf '{"time":"%s","job":%s}\n' "$(date -u +%FT%TZ)" "$status" >> private-job-status.jsonl
    remote logs > private-job.tmp
    mv private-job.tmp private-job.log
    if grep -q '^RIDE_9460_READY ' private-job.log; then exit 0; fi
    if [[ "$status" == *'"FAILED"'* || "$status" == *'"STOPPED"'* ]]; then exit 3; fi
    sleep 7
done
exit 4
