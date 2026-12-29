#!/usr/bin/env bash
# Import a distribution archive using a SHA-256 supplied separately by its publisher.
set -euo pipefail
export LC_ALL=C
unset TAR_OPTIONS
umask 077
fail() { printf 'Work-KB import: %s\n' "$1" >&2; exit 1; }
[[ $# == 3 ]] || fail 'usage: import-work-kb.sh ARCHIVE_OR_HTTPS_URL SHA256 SNAPSHOT_DIR'
source=$1 expected=$2 root=$3
[[ $expected =~ ^[a-f0-9]{64}$ ]] || fail 'invalid archive checksum'
mkdir -p -m 0755 -- "$root"
stage=$(mktemp -d -- "$root/.sonara-import.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
trap 'exit 1' HUP INT TERM
if [[ $source == https://* ]]; then
    curl -q --silent --fail --location --proto '=https' --proto-redir '=https' \
        --output "$stage/archive" -- "$source" || fail 'HTTPS download failed'
elif [[ $source == *://* ]]; then
    fail 'only HTTPS URLs are supported'
else
    cp -- "$source" "$stage/archive"
fi
archive=$stage/archive
hash_file() { sha256sum < "$1" | cut -d ' ' -f 1; }
[[ $(hash_file "$archive") == "$expected" ]] || fail 'archive checksum mismatch'
tar --quoting-style=escape -tzf "$archive" > "$stage/names"
[[ $(sort "$stage/names") == $'manifest.json\nwork_kb.sqlite' ]] || fail 'unexpected or duplicate archive members'
tar --quoting-style=escape -tvzf "$archive" > "$stage/types"
[[ $(cut -c1 "$stage/types") == $'-\n-' ]] || fail 'archive members must be regular files'
tar -xOzf "$archive" -- manifest.json > "$stage/manifest"
[[ $(wc -c < "$stage/manifest") -le 1024 ]] || fail 'oversized manifest'
# The distribution schema uses a single canonical JSON line with fixed field order.
pattern='^\{"schema":"sonara-work-kb/v1","sha256":"([a-f0-9]{64})","kb_version":"([a-f0-9]{64})"\}$'
[[ $(wc -l < "$stage/manifest") -le 1 && $(tr -d '\000' < "$stage/manifest" | wc -c) == $(wc -c < "$stage/manifest") ]] || fail 'invalid manifest'
[[ $(cat -- "$stage/manifest") =~ $pattern ]] || fail 'invalid manifest'
digest=${BASH_REMATCH[1]} version=${BASH_REMATCH[2]}
mkdir -- "$stage/snapshot"
db=$stage/snapshot/work_kb.db
tar -xOzf "$archive" -- work_kb.sqlite > "$db"
[[ $(hash_file "$db") == "$digest" ]] || fail 'database checksum mismatch'
[[ $(od -An -v -t x1 -N 16 -- "$db" | tr -d ' \n') == 53514c69746520666f726d6174203300 &&
   $(od -An -v -t x1 -j 18 -N 2 -- "$db" | tr -d ' \n') == 0101 ]] || fail 'expected sealed rollback-mode SQLite database'
chmod 0444 "$db"
chmod 0755 "$stage/snapshot"
sync -f -- "$db"
mv -T -n -- "$stage/snapshot" "$root/$digest"
published=$root/$digest/work_kb.db
[[ ! -L $root/$digest && ! -L $published && -f $published && $(hash_file "$published") == "$digest" ]] || fail 'existing snapshot differs'
for suffix in -wal -shm -journal; do
    [[ ! -e $published$suffix && ! -L $published$suffix ]] || fail 'unexpected SQLite companion'
done
printf '{"sha256":"%s","kb_version":"%s"}\n' "$digest" "$version" > "$stage/CURRENT"
chmod 0444 "$stage/CURRENT"
sync -f -- "$stage/CURRENT"
mv -T -- "$stage/CURRENT" "$root/CURRENT"
sync -f -- "$root"
printf 'Work-KB ready: %s (%s)\n' "$version" "$digest"
