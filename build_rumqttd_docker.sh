#!/bin/sh
set -eu

version=$(awk -F '"' '/^version = / { print $2; exit }' rumqttd/Cargo.toml)
docker build -t rumqttd:latest -t "rumqttd:$version" .
