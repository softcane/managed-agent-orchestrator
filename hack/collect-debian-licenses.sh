#!/bin/bash
# Run inside an image build, after installing/upgrading its runtime packages.
set -euo pipefail
root=${1:?Specify the license output directory}
mkdir -p "$root/os/copyright" "$root/os/sources"
dpkg-query -W -f='${binary:Package}\t${Version}\t${Architecture}\t${source:Package}\t${source:Version}\n' | sort > "$root/os/packages.tsv"
while IFS=$'\t' read -r package _version _arch _source _source_version; do
  name=${package%%:*}
  file="/usr/share/doc/$name/copyright"
  [[ -s "$file" ]] || { echo "Missing Debian copyright: $package" >&2; exit 1; }
  cp -L "$file" "$root/os/copyright/$name"
done < "$root/os/packages.tsv"
cp -RL /usr/share/common-licenses "$root/os/common-licenses"
# Exact sources accompany the object code, including original base-image packages.
sed -i 's/^Types: deb$/Types: deb deb-src/' /etc/apt/sources.list.d/debian.sources
apt-get update
cut -f4,5 "$root/os/packages.tsv" | sort -u > "$root/os/source-packages.tsv"
cd "$root/os/sources"
while IFS=$'\t' read -r source version; do
  apt-get source --download-only --only-source --yes "$source=$version"
done < "$root/os/source-packages.tsv"
cat > "$root/os/README.txt" <<'TEXT'
packages.tsv records the installed binary and source package versions.
copyright/ and common-licenses/ preserve Debian's copyright/license records.
sources/ contains the matching source archives and Debian patches downloaded
through the signed Debian archive metadata. These sources accompany this image;
no separate source download or written offer is needed to obtain these files.
TEXT
chmod -R a+rX "$root"
rm -rf /var/lib/apt/lists/*
