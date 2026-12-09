#!/usr/bin/env bash
set -e

source "/opt/ros/${ROS_DISTRO}/setup.bash"
export PATH="/opt/cambridge-venv/bin:${PATH}"

exec "$@"
