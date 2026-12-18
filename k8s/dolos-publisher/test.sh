#!/bin/sh
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
CHART="$ROOT/k8s/dolos-publisher/chart"
VALUES="$ROOT/k8s/dolos-publisher/tests/values.yaml"
OUT=$(mktemp -d)
trap 'rm -rf "$OUT"' EXIT

# The rendered document of one kind.
doc() {
    awk -v kind="$1" '/^---/ { found = 0 } $0 == "kind: " kind { found = 1 } found' "$2"
}

# The lines nested under the first key of that name.
under() {
    awk -v key="$1" '
        /^ *$/ { next }
        inside { match($0, /^ */); if (RLENGTH <= depth) exit; print }
        !inside && $0 ~ "^ *" key ":$" { inside = 1; match($0, /^ */); depth = RLENGTH }
    '
}

# The list item that starts with "- name: <name>".
item() {
    awk -v name="$1" '
        /^ *$/ { next }
        inside { match($0, /^ */); if (RLENGTH <= depth) exit; print }
        !inside && $0 ~ "^ *- name: " name "$" { inside = 1; print; match($0, /^ */); depth = RLENGTH }
    '
}

# A named container under containers or initContainers mounts a volume at path
# (read-write unless "ro" is passed as the 7th argument).
container_mount() {
    mount=$(doc "$1" "$2" | under "$3" | item "$4" | under volumeMounts | item "$5")
    if ! printf '%s\n' "$mount" | grep -Eq "^ +mountPath: $6$"; then
        echo "$2: $3/$4 does not mount volume $5 at $6" >&2
        exit 1
    fi
    if [ "${7:-rw}" = "rw" ] && printf '%s\n' "$mount" | grep -Fq readOnly; then
        echo "$2: $3/$4 mounts volume $5 read-only" >&2
        exit 1
    fi
    if [ "${7:-rw}" = "ro" ] && ! printf '%s\n' "$mount" | grep -Eq '^ +readOnly: true$'; then
        echo "$2: $3/$4 does not mount volume $5 read-only" >&2
        exit 1
    fi
}

# The Job (or the kind named third) mounts its volume named data read-write
# at /data in the publisher container, and that volume has the expected source line.
data_volume() {
    kind=${3:-Job}
    container_mount "$kind" "$1" containers publisher data /data rw
    doc "$kind" "$1" | under volumes | item data | grep -Fx "$2"
    if doc "$kind" "$1" | under volumes | item data | grep -Fq readOnly; then
        echo "$1: volume data is read-only at its source" >&2
        exit 1
    fi
}

helm lint "$CHART" --values "$VALUES"
helm template publisher "$CHART" --values "$VALUES" >"$OUT/default.yaml"
grep -F 'image: ghcr.io/txpipe/stelae-publisher:sha-deadbee' "$OUT/default.yaml"
grep -F 'command: ["/usr/local/bin/stelae-publisher"]' "$OUT/default.yaml"
grep -F -- '- /etc/publisher/dolos.toml' "$OUT/default.yaml"
grep -Fx '            - run' "$OUT/default.yaml"
grep -Fx '        runAsNonRoot: true' "$OUT/default.yaml"
grep -Fx '        fsGroup: 65532' "$OUT/default.yaml"
if grep -Fq 'state-epochs' "$OUT/default.yaml"; then
    echo "the chart still renders retained state epochs" >&2
    exit 1
fi
grep -F 'name: DOLOS_STELAE_USER' "$OUT/default.yaml"
grep -F 'name: DOLOS_STELAE_PASSWORD' "$OUT/default.yaml"
if grep -Eq -- 'entrypoint.sh|--allow-genesis' "$OUT/default.yaml"; then
    echo "default chart enabled genesis fallback or a shell entrypoint" >&2
    exit 1
fi

# /data: an emptyDir by default, a kept claim when persistence is on.
grep -Fx '          emptyDir: {}' "$OUT/default.yaml"
if grep -Eq 'PersistentVolumeClaim|persistentVolumeClaim|fsGroupChangePolicy' "$OUT/default.yaml"; then
    echo "default chart rendered a persistent /data" >&2
    exit 1
fi
data_volume "$OUT/default.yaml" '          emptyDir: {}'

helm lint "$CHART" --values "$VALUES" --set persistence.enabled=true
helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.enabled=true >"$OUT/claim.yaml"
grep -Fx 'kind: PersistentVolumeClaim' "$OUT/claim.yaml"
grep -Fx '    helm.sh/resource-policy: keep' "$OUT/claim.yaml"
grep -Fx '    - ReadWriteOnce' "$OUT/claim.yaml"
grep -Fx '  storageClassName: gp3' "$OUT/claim.yaml"
grep -Fx '      storage: 250Gi' "$OUT/claim.yaml"
grep -Fx '          persistentVolumeClaim:' "$OUT/claim.yaml"
grep -Fx '            claimName: publisher-data' "$OUT/claim.yaml"
grep -Fx '        fsGroupChangePolicy: OnRootMismatch' "$OUT/claim.yaml"
if grep -Fq 'emptyDir' "$OUT/claim.yaml"; then
    echo "persistent chart still mounted an emptyDir" >&2
    exit 1
fi
pvc_name=$(awk '/^kind: PersistentVolumeClaim$/ { pvc = 1 } pvc && /^  name: / { print $2; exit }' "$OUT/claim.yaml")
claim_name=$(sed -n 's/^ *claimName: //p' "$OUT/claim.yaml")
if [ -z "$pvc_name" ] || [ "$pvc_name" != "$claim_name" ]; then
    echo "the Job mounts '$claim_name' but the chart created '$pvc_name'" >&2
    exit 1
fi
doc PersistentVolumeClaim "$OUT/claim.yaml" | under metadata | under annotations |
    grep -Fx '    helm.sh/resource-policy: keep'
doc PersistentVolumeClaim "$OUT/claim.yaml" | under spec | under resources | under requests |
    grep -Fx '      storage: 250Gi'
data_volume "$OUT/claim.yaml" '            claimName: publisher-data'

helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.enabled=true \
    --set persistence.storageClassName= >"$OUT/default-class.yaml"
grep -Fx 'kind: PersistentVolumeClaim' "$OUT/default-class.yaml"
if grep -Fq 'storageClassName' "$OUT/default-class.yaml"; then
    echo "an empty storage class was rendered instead of omitted" >&2
    exit 1
fi

helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.enabled=true \
    --set persistence.existingClaim=mainnet-history \
    --set persistence.size= >"$OUT/existing.yaml"
grep -Fx '            claimName: mainnet-history' "$OUT/existing.yaml"
grep -Fx '        fsGroupChangePolicy: OnRootMismatch' "$OUT/existing.yaml"
if grep -Fq 'kind: PersistentVolumeClaim' "$OUT/existing.yaml"; then
    echo "an existing claim was also created" >&2
    exit 1
fi
data_volume "$OUT/existing.yaml" '            claimName: mainnet-history'

helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.existingClaim=mainnet-history >"$OUT/existing-off.yaml"
data_volume "$OUT/existing-off.yaml" '          emptyDir: {}'
if grep -Eq 'PersistentVolumeClaim|persistentVolumeClaim|mainnet-history' "$OUT/existing-off.yaml"; then
    echo "an existing claim was mounted with persistence off" >&2
    exit 1
fi

# The install notes say whether the run resumes a kept claim, and which.
# helm template skips NOTES.txt and Helm 3 install --dry-run needs a
# cluster, so a copy of the chart renders it through tpl.
cp -R "$CHART" "$OUT/notes-chart"
cp "$CHART/templates/NOTES.txt" "$OUT/notes-chart/notes.txt"
printf '%s\n' 'kind: Notes' 'text: {{ tpl (.Files.Get "notes.txt") . | toJson }}' \
    >"$OUT/notes-chart/templates/notes.yaml"
notes() {
    helm template publisher "$OUT/notes-chart" --values "$VALUES" "$@" \
        --show-only templates/notes.yaml | sed -n 's/^text: //p'
}
notes >"$OUT/notes-default.txt"
grep -F 'Initialization restores latest and fails closed.' "$OUT/notes-default.txt"
if grep -Fq 'resumes the stores' "$OUT/notes-default.txt"; then
    echo "default notes promised a kept claim" >&2
    exit 1
fi
notes --set persistence.enabled=true >"$OUT/notes-claim.txt"
grep -F '\nThe run resumes the stores kept on claim publisher-data.\n' "$OUT/notes-claim.txt"
notes --set persistence.enabled=true \
    --set persistence.existingClaim=mainnet-history \
    --set persistence.size= >"$OUT/notes-existing.txt"
grep -F '\nThe run resumes the stores kept on claim mainnet-history.\n' "$OUT/notes-existing.txt"
notes --set persistence.existingClaim=mainnet-history >"$OUT/notes-existing-off.txt"
grep -F 'Initialization restores latest and fails closed.' "$OUT/notes-existing-off.txt"
if grep -Fq 'resumes the stores' "$OUT/notes-existing-off.txt"; then
    echo "notes promised an existing claim with persistence off" >&2
    exit 1
fi
for mode in claim existing; do
    if grep -Fq 'Initialization restores latest' "$OUT/notes-$mode.txt"; then
        echo "$mode notes promised a fresh restore" >&2
        exit 1
    fi
done

if helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.enabled=true \
    --set persistence.size= >"$OUT/invalid.yaml" 2>&1; then
    echo "a created claim without a size was accepted" >&2
    exit 1
fi

if helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.enabled=true \
    --set persistence.existingclaim=mainnet-history >"$OUT/invalid.yaml" 2>&1; then
    echo "an unknown persistence key was accepted" >&2
    exit 1
fi

helm template publisher "$CHART" --values "$VALUES" \
    --set allowGenesisFallback=true >"$OUT/genesis.yaml"
grep -F -- '- --allow-genesis' "$OUT/genesis.yaml"

helm template publisher "$CHART" --values "$VALUES" \
    --set insecure=false >"$OUT/tls.yaml"
if grep -Fq -- '- --insecure' "$OUT/tls.yaml"; then
    echo "TLS configuration enabled insecure transport" >&2
    exit 1
fi

helm template publisher "$CHART" --values "$VALUES" \
    --set-string run=8 >"$OUT/counter.yaml"
grep -Fx '  name: preview-backfill-8' "$OUT/counter.yaml"

# A values file from before the diff chain names the retained epochs, which
# are gone: refused rather than read past.
for removed in 'stateEpochs={3,200}' 'stateEpochs={}'; do
    if helm template publisher "$CHART" --values "$VALUES" \
        --set "$removed" >"$OUT/invalid.yaml" 2>&1; then
        echo "a removed value was accepted: $removed" >&2
        exit 1
    fi
done

for invalid in image.repository=ghcr.io/txpipe/dolos repo= dolosToml= run=retry-one run=0 run=-1; do
    if helm template publisher "$CHART" --values "$VALUES" \
        --set-string "$invalid" >"$OUT/invalid.yaml" 2>&1; then
        echo "invalid configuration accepted: $invalid" >&2
        exit 1
    fi
done

# Direct upload remains opt-in and credentials are referenced, never rendered.
helm template publisher "$CHART" --values "$VALUES" \
    --set directS3SecretName=publisher-direct-s3 >"$OUT/direct.yaml"
doc Job "$OUT/direct.yaml" | grep -F -- '--direct-s3-config'
doc Job "$OUT/direct.yaml" | grep -F 'secretName: "publisher-direct-s3"'
doc Job "$OUT/direct.yaml" | grep -F 'key: direct-s3.json'
if grep -Eq -- '--direct-s3-config|--through' "$OUT/default.yaml"; then
    echo 'default publisher unexpectedly enables direct S3 or --through' >&2
    exit 1
fi

# Batching: all three flags or none, never a partial set the publisher refuses.
if grep -Eq -- '--batch-(epochs|scratch-mib|reserve-mib)' "$OUT/default.yaml"; then
    echo 'default publisher unexpectedly batches' >&2
    exit 1
fi
helm lint "$CHART" --values "$VALUES" \
    --set batch.epochs=4,batch.scratchMib=2200,batch.reserveMib=175
helm template publisher "$CHART" --values "$VALUES" \
    --set batch.epochs=4,batch.scratchMib=2200,batch.reserveMib=175 >"$OUT/batch.yaml"
doc Job "$OUT/batch.yaml" | under args |
    grep -A1 -Fx -- '            - --batch-epochs' | grep -Fx '            - "4"'
doc Job "$OUT/batch.yaml" | under args |
    grep -A1 -Fx -- '            - --batch-scratch-mib' | grep -Fx '            - "2200"'
doc Job "$OUT/batch.yaml" | under args |
    grep -A1 -Fx -- '            - --batch-reserve-mib' | grep -Fx '            - "175"'
helm template publisher "$CHART" --values "$VALUES" \
    --set-string batch.epochs=4,batch.scratchMib=2200,batch.reserveMib=175 >"$OUT/batch-string.yaml"
cmp "$OUT/batch.yaml" "$OUT/batch-string.yaml"
# A values file reads numbers as floats; a large size still renders as digits.
printf '%s\n' 'batch:' '  epochs: 4' '  scratchMib: 1048576' '  reserveMib: 175' >"$OUT/batch-values.yaml"
helm template publisher "$CHART" --values "$VALUES" --values "$OUT/batch-values.yaml" |
    grep -A1 -Fx -- '            - --batch-scratch-mib' | grep -Fx '            - "1048576"'

for invalid in \
    batch.epochs=4 \
    batch.epochs=4,batch.scratchMib=2200 \
    batch.scratchMib=2200,batch.reserveMib=175 \
    batch.reserveMib=175 \
    batch.epochs=1,batch.scratchMib=2200,batch.reserveMib=175 \
    batch.epochs=4,batch.scratchMib=0,batch.reserveMib=175 \
    batch.epochs=4,batch.scratchMib=2200,batch.reserveMib=175,batch.reserve=1; do
    if helm template publisher "$CHART" --values "$VALUES" \
        --set "$invalid" >"$OUT/invalid.yaml" 2>&1; then
        echo "invalid batch configuration accepted: $invalid" >&2
        exit 1
    fi
done

# A null override deletes its key: nulling one of a full set is a partial
# set, and nulling a value that was never set changes nothing.
printf '%s\n' 'batch:' '  epochs: 4' '  scratchMib: 2200' '  reserveMib: 175' >"$OUT/batch-full.yaml"
for key in epochs scratchMib reserveMib; do
    printf '%s\n' 'batch:' "  $key: null" >"$OUT/batch-null.yaml"
    if helm template publisher "$CHART" --values "$VALUES" --values "$OUT/batch-full.yaml" \
        --values "$OUT/batch-null.yaml" >"$OUT/invalid.yaml" 2>&1; then
        echo "partial batch configuration accepted: $key nulled in a values file" >&2
        exit 1
    fi
    if helm template publisher "$CHART" --values "$VALUES" \
        --set batch.epochs=4,batch.scratchMib=2200,batch.reserveMib=175 \
        --set "batch.$key=null" >"$OUT/invalid.yaml" 2>&1; then
        echo "partial batch configuration accepted: $key nulled with --set" >&2
        exit 1
    fi
done
helm template publisher "$CHART" --values "$VALUES" --set batch.epochs=null >"$OUT/batch-null-default.yaml"
cmp "$OUT/default.yaml" "$OUT/batch-null-default.yaml"

# Without a schedule the chart renders the one-shot Job and no CronJob.
grep -Fx 'kind: Job' "$OUT/default.yaml"
grep -Fx 'kind: Job' "$OUT/claim.yaml"
if grep -Fq 'kind: CronJob' "$OUT/default.yaml" "$OUT/claim.yaml"; then
    echo "a CronJob rendered without a schedule" >&2
    exit 1
fi
if helm template publisher "$CHART" --values "$VALUES" \
    --set run=null >"$OUT/invalid.yaml" 2>&1; then
    echo "a one-shot Job without run was accepted" >&2
    exit 1
fi
grep -Fq run "$OUT/invalid.yaml"

# With a schedule it renders a CronJob on the kept claim instead, with the
# Job's pod, and never a run beside one in flight.
helm lint "$CHART" --values "$VALUES" \
    --set persistence.enabled=true --set-string 'schedule=0 */6 * * *'
helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.enabled=true --set-string 'schedule=0 */6 * * *' >"$OUT/schedule.yaml"
grep -Fx 'kind: CronJob' "$OUT/schedule.yaml"
if grep -Fxq 'kind: Job' "$OUT/schedule.yaml"; then
    echo "a scheduled release also rendered the one-shot Job" >&2
    exit 1
fi
doc CronJob "$OUT/schedule.yaml" | under metadata | grep -Fx '  name: preview-publisher'
doc CronJob "$OUT/schedule.yaml" | grep -Fx '  schedule: "0 */6 * * *"'
doc CronJob "$OUT/schedule.yaml" | grep -Fx '  concurrencyPolicy: Forbid'
doc CronJob "$OUT/schedule.yaml" | grep -Fx '  startingDeadlineSeconds: 3600'
doc CronJob "$OUT/schedule.yaml" | grep -Fx '  suspend: false'
doc CronJob "$OUT/schedule.yaml" | grep -Fx '  successfulJobsHistoryLimit: 3'
doc CronJob "$OUT/schedule.yaml" | grep -Fx '  failedJobsHistoryLimit: 3'
doc CronJob "$OUT/schedule.yaml" | grep -Fx '      backoffLimit: 200'
doc CronJob "$OUT/schedule.yaml" | grep -Fx '      podReplacementPolicy: Failed'
doc CronJob "$OUT/schedule.yaml" | grep -Fx '            app: preview-publisher'
if grep -Fq activeDeadlineSeconds "$OUT/schedule.yaml"; then
    echo "a run deadline rendered without a value" >&2
    exit 1
fi
data_volume "$OUT/schedule.yaml" '                claimName: publisher-data' CronJob
doc Job "$OUT/claim.yaml" | under args | sed 's/^ *//' >"$OUT/job-args.txt"
doc CronJob "$OUT/schedule.yaml" | under args | sed 's/^ *//' >"$OUT/cron-args.txt"
grep -Fx -- '- run' "$OUT/cron-args.txt"
cmp "$OUT/job-args.txt" "$OUT/cron-args.txt"

# With a schedule run is ignored and may be absent.
helm template publisher "$CHART" --values "$VALUES" --set run=null \
    --set persistence.enabled=true --set-string 'schedule=0 */6 * * *' >"$OUT/schedule-norun.yaml"
cmp "$OUT/schedule.yaml" "$OUT/schedule-norun.yaml"

helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.enabled=true,suspend=true,activeDeadlineSeconds=86400 \
    --set-string 'schedule=0 */6 * * *' >"$OUT/schedule-suspend.yaml"
doc CronJob "$OUT/schedule-suspend.yaml" | grep -Fx '  suspend: true'
doc CronJob "$OUT/schedule-suspend.yaml" | grep -Fx '      activeDeadlineSeconds: 86400'

# A null CronJob number is left to the API default, never rendered as 0:
# a startingDeadlineSeconds of 0 would skip every run. A history limit of 0
# stays valid.
helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.enabled=true,startingDeadlineSeconds=null \
    --set successfulJobsHistoryLimit=null,failedJobsHistoryLimit=null \
    --set-string 'schedule=0 */6 * * *' >"$OUT/schedule-null.yaml"
for key in startingDeadlineSeconds successfulJobsHistoryLimit failedJobsHistoryLimit; do
    if grep -Fq "$key" "$OUT/schedule-null.yaml"; then
        echo "a null $key rendered" >&2
        exit 1
    fi
done
helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.enabled=true,successfulJobsHistoryLimit=0 \
    --set-string 'schedule=0 */6 * * *' >"$OUT/schedule-zero.yaml"
doc CronJob "$OUT/schedule-zero.yaml" | grep -Fx '  successfulJobsHistoryLimit: 0'

# Every scheduled run on an emptyDir would restore all of history.
if helm template publisher "$CHART" --values "$VALUES" \
    --set-string 'schedule=0 */6 * * *' >"$OUT/invalid.yaml" 2>&1; then
    echo "a schedule without persistence was accepted" >&2
    exit 1
fi
grep -Fq persistence.enabled "$OUT/invalid.yaml"

# The freshness check: nothing without its schedule.
for rendered in default claim schedule; do
    if grep -Fq 'preview-freshness' "$OUT/$rendered.yaml"; then
        echo "a freshness CronJob rendered without freshness.schedule ($rendered)" >&2
        exit 1
    fi
done

# The chart's repo is read with a reader Secret unless a test says otherwise.
fresh() {
    helm template publisher "$CHART" --values "$VALUES" \
        --set-string 'freshness.schedule=17 * * * *' --set freshness.deadlineHours=30 \
        --set freshness.resources.requests.cpu=100m \
        --set freshness.secretName=stelae-registry-reader "$@"
}
fresh_only() {
    fresh --show-only templates/freshness.yaml "$@"
}
helm lint "$CHART" --values "$VALUES" \
    --set-string 'freshness.schedule=17 * * * *' --set freshness.deadlineHours=30 \
    --set freshness.resources.requests.cpu=100m --set freshness.secretName=stelae-registry-reader

# Beside the one-shot Job, a CronJob of its own: the check's arguments, the
# ConfigMap, no /data, a deadline and a label of its own.
fresh >"$OUT/fresh.yaml"
grep -Fx 'kind: Job' "$OUT/fresh.yaml"
fresh_only >"$OUT/fresh-only.yaml"
grep -Fx '  name: preview-freshness' "$OUT/fresh-only.yaml"
grep -Fx '  schedule: "17 * * * *"' "$OUT/fresh-only.yaml"
grep -Fx '  concurrencyPolicy: Forbid' "$OUT/fresh-only.yaml"
grep -Fx '  successfulJobsHistoryLimit: 3' "$OUT/fresh-only.yaml"
grep -Fx '  failedJobsHistoryLimit: 3' "$OUT/fresh-only.yaml"
grep -Fx '      backoffLimit: 2' "$OUT/fresh-only.yaml"
grep -Fx '      activeDeadlineSeconds: 600' "$OUT/fresh-only.yaml"
under jobTemplate <"$OUT/fresh-only.yaml" | grep -Fx '        app.kubernetes.io/component: freshness'
grep -Fx '            app: preview-freshness' "$OUT/fresh-only.yaml"
fresh_only --set freshness.activeDeadlineSeconds=120 |
    grep -Fx '      activeDeadlineSeconds: 120'
# A null override drops the key in Helm's merge, so the default still holds.
fresh_only --set freshness.activeDeadlineSeconds=null |
    grep -Fx '      activeDeadlineSeconds: 600'
grep -F 'image: ghcr.io/txpipe/stelae-publisher:sha-deadbee' "$OUT/fresh-only.yaml"
under args <"$OUT/fresh-only.yaml" | sed 's/^ *//' >"$OUT/fresh-args.txt"
printf '%s\n' '- --config' '- /etc/publisher/dolos.toml' '- freshness' '- --repo' \
    '- "oci://registry.invalid/cardano/preview"' '- --deadline-hours' '- "30"' '- --insecure' \
    >"$OUT/fresh-args-want.txt"
cmp "$OUT/fresh-args.txt" "$OUT/fresh-args-want.txt"
under volumeMounts <"$OUT/fresh-only.yaml" | grep -Fx '                  mountPath: /etc/publisher'
under volumes <"$OUT/fresh-only.yaml" | grep -Fx '                name: publisher-config'
if grep -Eq '/data|name: data$|persistentVolumeClaim|emptyDir' "$OUT/fresh-only.yaml"; then
    echo "the freshness check mounts /data" >&2
    exit 1
fi
under resources <"$OUT/fresh-only.yaml" | grep -Fx '                  cpu: 100m'

# Credentials only from its own Secret, and only when named; with no Secret
# the check needs a root of its own, since the chart's is the write path.
cp "$OUT/fresh-only.yaml" "$OUT/fresh-secret.yaml"
item DOLOS_STELAE_USER <"$OUT/fresh-secret.yaml" | grep -Fx '                      name: stelae-registry-reader'
item DOLOS_STELAE_USER <"$OUT/fresh-secret.yaml" | grep -Fx '                      key: DOLOS_STELAE_REGISTRY_USER'
item DOLOS_STELAE_PASSWORD <"$OUT/fresh-secret.yaml" | grep -Fx '                      name: stelae-registry-reader'
item DOLOS_STELAE_PASSWORD <"$OUT/fresh-secret.yaml" | grep -Fx '                      key: DOLOS_STELAE_REGISTRY_PASSWORD'
if grep -Fq stelae-registry-publisher "$OUT/fresh-secret.yaml"; then
    echo "the freshness check read the publisher's Secret" >&2
    exit 1
fi
fresh_only --set-string freshness.secretName= \
    --set freshness.repo=oci://oci.example/cardano/preview >"$OUT/fresh-anonymous.yaml"
grep -Fx -- '                - "oci://oci.example/cardano/preview"' "$OUT/fresh-anonymous.yaml"
if grep -Eq 'DOLOS_STELAE|secretKeyRef|env:' "$OUT/fresh-anonymous.yaml"; then
    echo "the freshness check passes credentials without freshness.secretName" >&2
    exit 1
fi
if fresh --set-string freshness.secretName= >"$OUT/invalid.yaml" 2>&1; then
    echo "a freshness check of the chart's repo without a reader Secret rendered" >&2
    exit 1
fi
grep -Fq 'freshness.repo or freshness.secretName is required' "$OUT/invalid.yaml"

# Its own root and transport, else the chart's; placement and history are
# the release's.
fresh_only --set freshness.repo=oci://oci.example/cardano/preview \
    --set freshness.insecure=false >"$OUT/fresh-public.yaml"
grep -Fx -- '                - "oci://oci.example/cardano/preview"' "$OUT/fresh-public.yaml"
if grep -Fq -- '--insecure' "$OUT/fresh-public.yaml"; then
    echo "freshness.insecure=false still passed --insecure" >&2
    exit 1
fi
fresh_only --set insecure=false >"$OUT/fresh-tls.yaml"
if grep -Fq -- '--insecure' "$OUT/fresh-tls.yaml"; then
    echo "the freshness check did not take insecure from the chart" >&2
    exit 1
fi
fresh_only --set insecure=false --set freshness.insecure=true | grep -Fx -- '                - --insecure'
fresh_only --set nodeSelector.pool=spot --set 'tolerations[0].key=spot' \
    --set successfulJobsHistoryLimit=1,failedJobsHistoryLimit=5 \
    --set freshness.backoffLimit=0 >"$OUT/fresh-placed.yaml"
under nodeSelector <"$OUT/fresh-placed.yaml" | grep -Fx '            pool: spot'
under tolerations <"$OUT/fresh-placed.yaml" | grep -Fx '            - key: spot'
grep -Fx '  successfulJobsHistoryLimit: 1' "$OUT/fresh-placed.yaml"
grep -Fx '  failedJobsHistoryLimit: 5' "$OUT/fresh-placed.yaml"
grep -Fx '      backoffLimit: 0' "$OUT/fresh-placed.yaml"
# A values file reads numbers as floats; the deadline still renders as digits.
printf '%s\n' 'freshness:' '  schedule: "17 * * * *"' '  deadlineHours: 1000000' \
    '  resources: { requests: { cpu: 100m } }' '  secretName: stelae-registry-reader' \
    >"$OUT/fresh-values.yaml"
helm template publisher "$CHART" --values "$VALUES" --values "$OUT/fresh-values.yaml" \
    --show-only templates/freshness.yaml |
    grep -A1 -Fx -- '                - --deadline-hours' | grep -Fx '                - "1000000"'

# Beside the scheduled publisher too, which it leaves as it was.
helm lint "$CHART" --values "$VALUES" \
    --set persistence.enabled=true --set-string 'schedule=0 */6 * * *' \
    --set-string 'freshness.schedule=17 * * * *' --set freshness.deadlineHours=30 \
    --set freshness.resources.requests.cpu=100m --set freshness.secretName=stelae-registry-reader
fresh --set persistence.enabled=true --set-string 'schedule=0 */6 * * *' >"$OUT/fresh-schedule.yaml"
[ "$(grep -cFx 'kind: CronJob' "$OUT/fresh-schedule.yaml")" -eq 2 ]
grep -Fx '  name: preview-publisher' "$OUT/fresh-schedule.yaml"
grep -Fx '  name: preview-freshness' "$OUT/fresh-schedule.yaml"
if grep -Fxq 'kind: Job' "$OUT/fresh-schedule.yaml"; then
    echo "a scheduled release with a freshness check rendered the one-shot Job" >&2
    exit 1
fi
helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.enabled=true --set-string 'schedule=0 */6 * * *' \
    --show-only templates/cronjob.yaml >"$OUT/publisher-alone.yaml"
fresh --set persistence.enabled=true --set-string 'schedule=0 */6 * * *' \
    --show-only templates/cronjob.yaml >"$OUT/publisher-beside.yaml"
cmp "$OUT/publisher-alone.yaml" "$OUT/publisher-beside.yaml"

# A schedule needs its deadline and resources; a deadline is whole hours.
for invalid in freshness.deadlineHours=null freshness.resources=null \
    freshness.deadlineHours=0 freshness.deadlineHours=-1 freshness.deadline=30 \
    freshness.repo=registry.invalid/cardano/preview freshness.activeDeadlineSeconds=0; do
    if fresh --set "$invalid" >"$OUT/invalid.yaml" 2>&1; then
        echo "invalid freshness configuration accepted: $invalid" >&2
        exit 1
    fi
done
fresh --set freshness.deadlineHours=null >"$OUT/invalid.yaml" 2>&1 || true
grep -Fq 'freshness.deadlineHours is required' "$OUT/invalid.yaml"
fresh --set freshness.resources=null >"$OUT/invalid.yaml" 2>&1 || true
grep -Fq 'freshness.resources is required' "$OUT/invalid.yaml"

# The install notes name the check only when it is scheduled.
if grep -Fq freshness "$OUT/notes-default.txt"; then
    echo "default notes named a freshness check" >&2
    exit 1
fi
notes --set-string 'freshness.schedule=17 * * * *' --set freshness.deadlineHours=30 \
    --set freshness.resources.requests.cpu=100m --set freshness.secretName=stelae-registry-reader \
    >"$OUT/notes-fresh.txt"
grep -F 'CronJob preview-freshness checks oci://registry.invalid/cardano/preview on' "$OUT/notes-fresh.txt"
grep -F 'or that the check could\nnot read it' "$OUT/notes-fresh.txt"
notes --values "$OUT/fresh-values.yaml" | grep -F 'started 1000000 or more hours ago'
# The publisher's runs, listed for following, leave the freshness Jobs out.
notes --set persistence.enabled=true --set-string 'schedule=0 */6 * * *' \
    --values "$OUT/fresh-values.yaml" |
    grep -F 'get jobs -l app.kubernetes.io/instance=publisher,app.kubernetes.io/component!=freshness'

# Anchors: defaults render nothing new in ConfigMap, workloads or notes.
for rendered in default claim schedule; do
    if grep -Eq '\[anchors\]|anchors-backfill|initContainers|oras' "$OUT/$rendered.yaml"; then
        echo "default chart rendered anchors config or backfill ($rendered)" >&2
        exit 1
    fi
done
if grep -Fq 'anchors-backfill' "$OUT/notes-default.txt"; then
    echo "default notes named an anchors backfill job" >&2
    exit 1
fi

# Enabling anchors renders [anchors] with defaults intact, without [anchors.fetch].
helm lint "$CHART" --values "$VALUES" --set anchors.enabled=true
helm template publisher "$CHART" --values "$VALUES" \
    --set anchors.enabled=true >"$OUT/anchors-on.yaml"
doc ConfigMap "$OUT/anchors-on.yaml" | grep -Fx '    [anchors]'
doc ConfigMap "$OUT/anchors-on.yaml" | grep -Fx '    enabled = true'
doc ConfigMap "$OUT/anchors-on.yaml" | grep -Fx '    backfill_required = true'
if grep -Fq '[anchors.fetch]' "$OUT/anchors-on.yaml"; then
    echo "anchors.enabled=true rendered [anchors.fetch] with no fetch overrides" >&2
    exit 1
fi
if grep -Fq 'anchors-backfill' "$OUT/anchors-on.yaml"; then
    echo "anchors.enabled=true rendered the backfill job" >&2
    exit 1
fi

# Fetch overrides render in order, and large numbers render as digits.
cat >"$OUT/anchors-fetch.yaml" <<'EOF'
anchors:
  enabled: true
  backfillRequired: false
  fetch:
    gateways:
      - https://gw2.example
      - http://gw1.example:8080
    userAgent: custom-agent/1.0
    deadlineSecs: 1000000
EOF
helm lint "$CHART" --values "$VALUES" --values "$OUT/anchors-fetch.yaml"
helm template publisher "$CHART" --values "$VALUES" --values "$OUT/anchors-fetch.yaml" >"$OUT/anchors-custom.yaml"
doc ConfigMap "$OUT/anchors-custom.yaml" | grep -Fx '    enabled = true'
doc ConfigMap "$OUT/anchors-custom.yaml" | grep -Fx '    backfill_required = false'
doc ConfigMap "$OUT/anchors-custom.yaml" | grep -Fx '    [anchors.fetch]'
doc ConfigMap "$OUT/anchors-custom.yaml" | grep -Fx '    gateways = ["https://gw2.example", "http://gw1.example:8080"]'
doc ConfigMap "$OUT/anchors-custom.yaml" | grep -Fx '    user_agent = "custom-agent/1.0"'
doc ConfigMap "$OUT/anchors-custom.yaml" | grep -Fx '    deadline_secs = 1000000'

# Explicit empty gateways disables IPFS resolution; fetch overrides also render
# when anchors.enabled is false so the backfill job uses them.
printf '%s\n' 'anchors:' '  fetch:' '    gateways: []' >"$OUT/anchors-empty-gw.yaml"
helm template publisher "$CHART" --values "$VALUES" --values "$OUT/anchors-empty-gw.yaml" >"$OUT/anchors-empty-gw-out.yaml"
doc ConfigMap "$OUT/anchors-empty-gw-out.yaml" | grep -Fx '    enabled = false'
doc ConfigMap "$OUT/anchors-empty-gw-out.yaml" | grep -Fx '    gateways = []'

# Duplicate [anchors] in dolosToml is refused when chart anchors values are active.
cat >"$OUT/anchors-dup.yaml" <<'EOF'
dolosToml: |
  compatibility = "v2-beta.1"
  [chain]
  protocol = "cardano"
  network = "preview"
  [anchors]
  enabled = true
anchors:
  enabled: true
EOF
if helm template publisher "$CHART" --values "$VALUES" --values "$OUT/anchors-dup.yaml" >"$OUT/invalid.yaml" 2>&1; then
    echo "duplicate [anchors] in dolosToml and chart values was accepted" >&2
    exit 1
fi
grep -Fq 'dolosToml already defines [anchors]' "$OUT/invalid.yaml"

# Anchors backfill Job: digest-pinned OCI artifact, init container, publisher args.
DIGEST="sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
ARTIFACT="registry.invalid/cardano/preview/anchors-backfill@$DIGEST"
anchors_backfill() {
    helm template publisher "$CHART" --values "$VALUES" \
        --set persistence.enabled=true \
        --set-string 'schedule=0 */6 * * *' \
        --set suspend=true \
        --set anchors.backfill.enabled=true \
        --set anchors.backfill.run=1 \
        --set-string "anchors.backfill.artifact=$ARTIFACT" "$@"
}
helm lint "$CHART" --values "$VALUES" \
    --set persistence.enabled=true \
    --set-string 'schedule=0 */6 * * *' \
    --set suspend=true \
    --set anchors.backfill.enabled=true \
    --set anchors.backfill.run=1 \
    --set-string "anchors.backfill.artifact=$ARTIFACT"
anchors_backfill >"$OUT/ab-full.yaml"
grep -Fx 'kind: CronJob' "$OUT/ab-full.yaml"
grep -Fx 'kind: Job' "$OUT/ab-full.yaml"
anchors_backfill --show-only templates/anchors-backfill.yaml >"$OUT/ab.yaml"
grep -Fx '  name: preview-anchors-backfill-1' "$OUT/ab.yaml"
grep -Fx '    app.kubernetes.io/component: anchors-backfill' "$OUT/ab.yaml"
grep -Fx '        app: preview-anchors-backfill' "$OUT/ab.yaml"
grep -Fx '  podReplacementPolicy: Failed' "$OUT/ab.yaml"
grep -Fx '        runAsNonRoot: true' "$OUT/ab.yaml"
grep -Fx '        fsGroup: 65532' "$OUT/ab.yaml"
grep -Fx '        fsGroupChangePolicy: OnRootMismatch' "$OUT/ab.yaml"
under initContainers <"$OUT/ab.yaml" | grep -Fx '        - name: unpack-anchors-backfill'
under initContainers <"$OUT/ab.yaml" | grep -Fx '          image: ghcr.io/oras-project/oras:v1.3.0'
under initContainers <"$OUT/ab.yaml" | grep -Fx '            runAsUser: 65532'
under initContainers <"$OUT/ab.yaml" | grep -Fx '            runAsGroup: 65532'
under initContainers <"$OUT/ab.yaml" | grep -F -- '--plain-http'
under initContainers <"$OUT/ab.yaml" | grep -Fx "            - \"$ARTIFACT\""
under initContainers <"$OUT/ab.yaml" | grep -F 'name: stelae-registry-publisher'
under containers <"$OUT/ab.yaml" | under args | sed 's/^ *//' >"$OUT/ab-args.txt"
printf '%s\n' '- --config' '- /etc/publisher/dolos.toml' '- anchors' '- backfill' \
    '- --sets' '- /data/anchors-backfill/sets' '- --recovered' '- /data/anchors-backfill/recovered' \
    '- --repo' '- "oci://registry.invalid/cardano/preview"' '- --insecure' '- --concurrency' '- "4"' \
    >"$OUT/ab-args-want.txt"
cmp "$OUT/ab-args.txt" "$OUT/ab-args-want.txt"
container_mount Job "$OUT/ab.yaml" initContainers unpack-anchors-backfill data /data rw
container_mount Job "$OUT/ab.yaml" containers publisher data /data rw
container_mount Job "$OUT/ab.yaml" containers publisher preview-config /etc/publisher rw
data_volume "$OUT/ab.yaml" '            claimName: publisher-data'
doc Job "$OUT/ab.yaml" | under volumes | item data | grep -Fx '          persistentVolumeClaim:'
doc Job "$OUT/ab.yaml" | under volumes | item preview-config | grep -Fx '          configMap:'
doc Job "$OUT/ab.yaml" | under volumes | item preview-config | grep -Fx '            name: publisher-config'

# anchors.backfill.through: omitted/null renders no --through; integer or
# numeric string renders --through "<SEQ>" (including 0 and large digits).
anchors_backfill --show-only templates/anchors-backfill.yaml \
    --set anchors.backfill.through=null >"$OUT/ab-through-null.yaml"
cmp "$OUT/ab.yaml" "$OUT/ab-through-null.yaml"

anchors_backfill --show-only templates/anchors-backfill.yaml \
    --set anchors.backfill.through=674 >"$OUT/ab-through.yaml"
under containers <"$OUT/ab-through.yaml" | under args |
    grep -A1 -Fx -- '            - --through' | grep -Fx '            - "674"'
anchors_backfill --show-only templates/anchors-backfill.yaml \
    --set-string anchors.backfill.through=674 >"$OUT/ab-through-str.yaml"
cmp "$OUT/ab-through.yaml" "$OUT/ab-through-str.yaml"

anchors_backfill --show-only templates/anchors-backfill.yaml \
    --set anchors.backfill.through=0 >"$OUT/ab-through-zero.yaml"
under containers <"$OUT/ab-through-zero.yaml" | under args |
    grep -A1 -Fx -- '            - --through' | grep -Fx '            - "0"'

printf '%s\n' 'anchors:' '  backfill:' '    through: 1000000' >"$OUT/ab-through-large.yaml"
anchors_backfill --show-only templates/anchors-backfill.yaml \
    --values "$OUT/ab-through-large.yaml" | under containers | under args |
    grep -A1 -Fx -- '            - --through' | grep -Fx '            - "1000000"'

# oci:// prefix on artifact is accepted and stripped for oras pull; direct S3
# and per-artifact TLS/anonymous overrides work as documented.
anchors_backfill --show-only templates/anchors-backfill.yaml \
    --set-string "anchors.backfill.artifact=oci://$ARTIFACT" \
    --set directS3SecretName=publisher-direct-s3 \
    --set anchors.backfill.insecure=false \
    --set-string anchors.backfill.secretName= >"$OUT/ab-ext.yaml"
under initContainers <"$OUT/ab-ext.yaml" | grep -Fx "            - \"$ARTIFACT\""
if under initContainers <"$OUT/ab-ext.yaml" | grep -Eq -- '--plain-http|DOLOS_STELAE_USER'; then
    echo "init container kept --plain-http or credentials when disabled" >&2
    exit 1
fi
under containers <"$OUT/ab-ext.yaml" | grep -F -- '--direct-s3-config'
under containers <"$OUT/ab-ext.yaml" | grep -F 'name: DOLOS_STELAE_USER'
container_mount Job "$OUT/ab-ext.yaml" containers publisher direct-s3 /run/direct-s3 ro
doc Job "$OUT/ab-ext.yaml" | under volumes | item direct-s3 | grep -Fx '            secretName: "publisher-direct-s3"'

# Install notes name the backfill job and remind to clear suspend.
notes --set persistence.enabled=true --set-string 'schedule=0 */6 * * *' --set suspend=true \
    --set anchors.backfill.enabled=true --set anchors.backfill.run=1 \
    --set-string "anchors.backfill.artifact=$ARTIFACT" >"$OUT/notes-ab.txt"
grep -F "Job preview-anchors-backfill-1 pulls" "$OUT/notes-ab.txt"
grep -F "$DIGEST" "$OUT/notes-ab.txt"
grep -F "clear suspend" "$OUT/notes-ab.txt"

# Backfill Job refusals: no persistence, one-shot mode (empty schedule), active schedule.
if helm template publisher "$CHART" --values "$VALUES" \
    --set anchors.backfill.enabled=true --set anchors.backfill.run=1 \
    --set-string "anchors.backfill.artifact=$ARTIFACT" >"$OUT/invalid.yaml" 2>&1; then
    echo "anchors backfill without persistence was accepted" >&2
    exit 1
fi
grep -Fq 'anchors.backfill.enabled needs persistence.enabled' "$OUT/invalid.yaml"

for extra in '' '--set suspend=true' '--set anchors.enabled=true --set persistence.existingClaim=mainnet-history --set persistence.size='; do
    # shellcheck disable=SC2086
    if helm template publisher "$CHART" --values "$VALUES" \
        --set persistence.enabled=true $extra \
        --set anchors.backfill.enabled=true --set anchors.backfill.run=1 \
        --set-string "anchors.backfill.artifact=$ARTIFACT" >"$OUT/invalid.yaml" 2>&1; then
        echo "anchors backfill in one-shot mode was accepted ($extra)" >&2
        exit 1
    fi
    grep -Fq 'requires schedule and suspend: true' "$OUT/invalid.yaml"
done

if helm template publisher "$CHART" --values "$VALUES" \
    --set persistence.enabled=true --set-string 'schedule=0 */6 * * *' \
    --set anchors.backfill.enabled=true --set anchors.backfill.run=1 \
    --set-string "anchors.backfill.artifact=$ARTIFACT" >"$OUT/invalid.yaml" 2>&1; then
    echo "anchors backfill beside an unsuspended schedule was accepted" >&2
    exit 1
fi
grep -Fq 'suspend: true' "$OUT/invalid.yaml"

# Digest-less artifact references and wrong types fail the schema.
for bad_ref in \
    "registry.invalid/cardano/preview/anchors-backfill:v1" \
    "registry.invalid/cardano/preview/anchors-backfill" \
    "registry.invalid/cardano/preview/anchors-backfill@sha256:deadbeef" \
    "registry.invalid/cardano/preview/anchors-backfill@sha256:0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"; do
    if anchors_backfill --set-string "anchors.backfill.artifact=$bad_ref" >"$OUT/invalid.yaml" 2>&1; then
        echo "artifact without a valid sha256 digest was accepted: $bad_ref" >&2
        exit 1
    fi
    grep -Fq 'schema' "$OUT/invalid.yaml"
done

for bad_yaml in \
    'anchors: { enabled: "yes" }' \
    'anchors: { backfillRequired: "no" }' \
    'anchors: { fetch: { gateways: "https://ipfs.io" } }' \
    'anchors: { fetch: { gateways: [123] } }' \
    'anchors: { fetch: { gateways: ["ftp://gw.example"] } }' \
    'anchors: { fetch: { userAgent: 123 } }' \
    'anchors: { fetch: { deadlineSecs: "900" } }' \
    'anchors: { fetch: { deadlineSecs: 0 } }' \
    'anchors: { backfill: { enabled: "true" } }' \
    'anchors: { backfill: { enabled: true, run: 1 } }' \
    "anchors: { backfill: { enabled: true, artifact: \"$ARTIFACT\" } }" \
    "anchors: { backfill: { enabled: true, run: 0, artifact: \"$ARTIFACT\" } }" \
    "anchors: { backfill: { enabled: true, run: 1, artifact: \"$ARTIFACT\", through: -1 } }" \
    "anchors: { backfill: { enabled: true, run: 1, artifact: \"$ARTIFACT\", through: \"-1\" } }" \
    "anchors: { backfill: { enabled: true, run: 1, artifact: \"$ARTIFACT\", through: \"abc\" } }" \
    "anchors: { backfill: { enabled: true, run: 1, artifact: \"$ARTIFACT\", through: \"\" } }" \
    "anchors: { backfill: { enabled: true, run: 1, artifact: \"$ARTIFACT\", through: true } }" \
    "anchors: { backfill: { enabled: true, run: 1, artifact: \"$ARTIFACT\", through: 674.5 } }" \
    "anchors: { backfill: { enabled: true, run: 1, artifact: \"$ARTIFACT\", through: \"01\" } }" \
    'anchors: { export: "/tmp/export" }' \
    'anchors: { fetch: { unknown: 1 } }' \
    'anchors: { backfill: { unknown: 1 } }'; do
    printf '%s\n' "$bad_yaml" >"$OUT/bad-anchors.yaml"
    if helm template publisher "$CHART" --values "$VALUES" \
        --set persistence.enabled=true --set-string 'schedule=0 */6 * * *' --set suspend=true \
        --values "$OUT/bad-anchors.yaml" >"$OUT/invalid.yaml" 2>&1; then
        echo "invalid anchors schema input was accepted: $bad_yaml" >&2
        exit 1
    fi
    grep -Fq 'schema' "$OUT/invalid.yaml"
done
