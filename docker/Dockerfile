ARG ROS_DISTRO=jazzy
FROM ros:${ROS_DISTRO}-ros-base

ARG ROS_DISTRO=jazzy
ENV ROS_DISTRO=${ROS_DISTRO}
ENV DEBIAN_FRONTEND=noninteractive
ENV PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-venv \
    python3-pip \
    chrony \
    ros-${ROS_DISTRO}-rosbag2-storage-mcap \
    ros-${ROS_DISTRO}-sensor-msgs \
    ros-${ROS_DISTRO}-image-transport \
    ros-${ROS_DISTRO}-rmw-cyclonedds-cpp \
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /workspace

# Create a virtualenv that inherits system ROS 2 Python packages (rclpy, sensor_msgs)
RUN python3 -m venv --system-site-packages /opt/cambridge-venv
ENV PATH="/opt/cambridge-venv/bin:${PATH}"

COPY pyproject.toml README.md ./
COPY src ./src

RUN uv pip install --python /opt/cambridge-venv/bin/python --no-cache .

COPY docker/entrypoint.sh /usr/local/bin/cambridge-entrypoint.sh
RUN chmod +x /usr/local/bin/cambridge-entrypoint.sh

ENTRYPOINT ["/usr/local/bin/cambridge-entrypoint.sh"]
CMD ["sh", "-c", "cambridge ros2-bridge --config ${CAMBRIDGE_CONFIG:-/workspace/configs/macos_ros2_docker.yaml} --connect ${ZENOH_CONNECT:-tcp/host.docker.internal:7447}"]
