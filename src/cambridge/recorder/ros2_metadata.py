"""Generate standard ROS 2 `metadata.yaml` for rosbag2 MCAP playback."""

from __future__ import annotations

from pathlib import Path

import yaml
from mcap.reader import make_reader


def write_ros2_bag_metadata(mcap_path: str | Path) -> Path:
    """Inspect an MCAP file and write a sibling ROS 2 `metadata.yaml`.

    Enables both `ros2 bag play <file>.mcap` and `ros2 bag play <session_dir>`
    across ROS 2 Humble, Iron, and Jazzy.
    """
    mcap_file = Path(mcap_path)
    with mcap_file.open("rb") as f:
        reader = make_reader(f)
        summary = reader.get_summary()

    start_ns = 0
    end_ns = 0
    total_msgs = 0
    topics_with_counts: list[dict[str, object]] = []

    if summary is not None and summary.statistics is not None:
        stats = summary.statistics
        start_ns = int(stats.message_start_time)
        end_ns = int(stats.message_end_time)
        total_msgs = int(stats.message_count)

        for ch_id, ch in sorted(summary.channels.items()):
            schema = summary.schemas.get(ch.schema_id)
            msg_count = int(stats.channel_message_counts.get(ch_id, 0))
            topics_with_counts.append(
                {
                    "topic_metadata": {
                        "name": ch.topic,
                        "type": schema.name if schema is not None else "",
                        "serialization_format": ch.message_encoding or "cdr",
                        "offered_qos_profiles": "",
                    },
                    "message_count": msg_count,
                }
            )

    duration_ns = max(0, end_ns - start_ns)
    metadata_doc = {
        "rosbag2_bagfile_information": {
            "version": 6,
            "storage_identifier": "mcap",
            "duration": {"nanoseconds": duration_ns},
            "starting_time": {"nanoseconds_since_epoch": start_ns},
            "message_count": total_msgs,
            "topics_with_message_count": topics_with_counts,
            "compression_format": "",
            "compression_mode": "",
            "relative_file_paths": [mcap_file.name],
            "files": [
                {
                    "path": mcap_file.name,
                    "starting_time": {"nanoseconds_since_epoch": start_ns},
                    "duration": {"nanoseconds": duration_ns},
                    "message_count": total_msgs,
                }
            ],
        }
    }

    out_path = mcap_file.parent / "metadata.yaml"
    with out_path.open("w", encoding="utf-8") as f:
        yaml.safe_dump(metadata_doc, f, sort_keys=False)
    return out_path
