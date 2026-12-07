#!/bin/sh
# Complete a private Linux rootfs containing an already verified bin/nanofaas.
# The scratch directory is private to the caller and outside the rootfs.
set -eu

if [ "$#" -ne 2 ]; then
    printf 'Usage: %s ROOTFS SCRATCH_DIRECTORY\n' "$0" >&2
    exit 2
fi
rootfs=$1
scratch=$2
binary="$rootfs/bin/nanofaas"
test -x "$binary"
test -d "$scratch"

mkdir -p "$rootfs/data" "$rootfs/etc/ssl/certs"
cp /etc/ssl/certs/ca-certificates.crt "$rootfs/etc/ssl/certs/"
LC_ALL=C ldd "$binary" > "$scratch/libraries"
awk '
    $2 == "=>" && $3 == "not" && $4 == "found" {
        print "error: required shared library " $1 " not found" > "/dev/stderr"
        missing = 1
    }
    $2 == "=>" && $3 ~ /^\// {print $3}
    $1 ~ /^\// {print $1}
    END {exit missing}
' "$scratch/libraries" > "$scratch/library-paths"
while IFS= read -r library; do
    mkdir -p "$rootfs$(dirname "$library")"
    cp -L "$library" "$rootfs$library"
done < "$scratch/library-paths"
