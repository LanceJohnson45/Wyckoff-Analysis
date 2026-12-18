"""在 PG 宿主机采样行情数据盘，通过容器内本地套接字发布单条状态。"""

import argparse
import os
import subprocess

SCHEMA = """
CREATE TABLE IF NOT EXISTS public.market_disk_status (
    singleton boolean PRIMARY KEY CHECK (singleton),
    free_bytes bigint NOT NULL CHECK (free_bytes >= 0),
    sampled_at timestamptz NOT NULL
);
"""
PUBLISH = """
INSERT INTO public.market_disk_status (singleton, free_bytes, sampled_at)
VALUES (true, :'available'::bigint, clock_timestamp())
ON CONFLICT (singleton) DO UPDATE
SET free_bytes = excluded.free_bytes, sampled_at = excluded.sampled_at;
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--init", action="store_true")
    parser.add_argument("container")
    parser.add_argument("database")
    parser.add_argument("user")
    parser.add_argument("data_dir")
    args = parser.parse_args()
    fs = os.statvfs(args.data_dir)
    # 使用普通用户可用块，排除 root 保留空间。
    available = fs.f_bavail * fs.f_frsize
    command = ["docker", "exec", "-i", "-u", "postgres", args.container, "psql", "-Xq"]
    command += [
        "-U",
        args.user,
        "-d",
        args.database,
        "-v",
        "ON_ERROR_STOP=1",
        "-v",
        f"available={available}",
    ]
    subprocess.run(
        command,
        input=(SCHEMA if args.init else "") + PUBLISH,
        text=True,
        timeout=15,
        check=True,
    )


if __name__ == "__main__":
    main()
