"""命令行入口：回放场景并输出发布结论。"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .service import (
    ScenarioError,
    discover_scenarios,
    dump,
    load_scenario,
    run_messages,
)

DEFAULT_SCENARIOS = Path(__file__).resolve().parent.parent / "examples"
NEEDS_ATTENTION = {"pending", "unroutable"}


def format_report(name: str, output: list[dict]) -> str:
    lines = [f"== {name} =="]
    for entry in output:
        reply = entry["reply"]
        if entry["kind"] == "publish":
            lines.append(
                f"at {entry['at']:>3} publish {reply['id']}: {reply['status']}"
                f" -> {reply['uids']}"
            )
        elif entry["kind"] == "inspect":
            lines.append(
                f"at {entry['at']:>3} inspect {reply['id']}: {reply['status']}"
                f" delivered={reply['delivered']} denied={reply['denied']}"
                f" pending={reply['pending']} missing={reply['missing_required']}"
            )
        else:
            uids = [message["id"] for message in reply]
            lines.append(
                f"at {entry['at']:>3} poll {entry['record'].get('uid')}: {uids}"
            )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="回放本地主题交换演练资料")
    parser.add_argument(
        "scenarios",
        nargs="*",
        type=Path,
        help="JSONL 场景文件或目录；省略时使用项目 examples",
    )
    parser.add_argument("--json", action="store_true", help="输出完整 JSON 回执")
    parser.add_argument(
        "--explain",
        metavar="PUBLISH_ID",
        help="回放后查询该发布 id 的路径与欠下的写入",
    )
    args = parser.parse_args(argv)

    paths: list[Path] = []
    for item in args.scenarios or [DEFAULT_SCENARIOS]:
        if item.is_dir():
            paths.extend(discover_scenarios(item))
        else:
            paths.append(item)
    if not paths:
        print("没有可读取的场景", file=sys.stderr)
        return 2

    status = 0
    for path in paths:
        try:
            messages = load_scenario(path)
            service, output = run_messages(messages)
        except (ScenarioError, ValueError, OSError) as error:
            print(f"{path.name}: {error}", file=sys.stderr)
            status = 2
            continue
        if args.json:
            print(
                json.dumps(
                    {
                        "scenario": path.name,
                        "replies": output,
                        "publications": {
                            pid: service.describe(pid) for pid in service.publications
                        },
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
        else:
            print(format_report(path.name, output))
        if args.explain:
            try:
                print(dump(service, args.explain))
            except ScenarioError as error:
                print(f"{path.name}: {error}", file=sys.stderr)
                status = 2
        for pid in service.publications:
            if service.describe(pid)["status"] in NEEDS_ATTENTION:
                status = max(status, 1)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
