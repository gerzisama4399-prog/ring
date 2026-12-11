import asyncio
import sqlite3
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from ring_hub_store import DB_NAME, database, initialize, save_recording


ROOT = Path(__file__).resolve().parent
TOOLS = {"list_unused_important_slices", "get_mcp_slices", "confirm_slice_absorbed"}


def overview(path):
    with database(path, readonly=True) as db:
        print("录音摘要")
        print(f"  共 {db.execute('SELECT COUNT(*) FROM recordings').fetchone()[0]} 条录音")
        for row in db.execute("""
            SELECT filename, recorded_at, duration_sec, summary FROM recordings
            ORDER BY recorded_at DESC LIMIT 10
        """):
            print(f"  • {row['filename']} ｜ {row['recorded_at']} ｜ {row['duration_sec']:.1f} 秒")
            print(f"    {row['summary'][:100]}")

        print("\nMCP 共享总览")
        total, shared = db.execute("SELECT COUNT(*), COALESCE(SUM(in_mcp), 0) FROM slices").fetchone()
        print(f"  共 {total} 个切片，其中 {shared} 个已标记共享")
        for row in db.execute("""
            SELECT s.id, s.title, s.category, s.importance, s.topic_tag, s.start_time, s.end_time,
                   s.in_mcp, r.filename, r.recorded_at
            FROM slices s JOIN recordings r ON r.id = s.recording_id
            ORDER BY r.recorded_at DESC, s.start_time LIMIT 20
        """):
            eligible = "已进 MCP" if row["in_mcp"] else "仅本地"
            print(f"  • {eligible} ｜ {row['importance']} ｜ {row['category']} ｜ {row['topic_tag']} ｜ {row['title']}")
            print(f"    {row['id']} ｜ {row['filename']} ｜ {row['recorded_at']} ｜ {row['start_time']} 至 {row['end_time']}")

        print("\nAI 使用总账")
        print(f"  共 {db.execute('SELECT COUNT(*) FROM usage_ledger').fetchone()[0]} 条回执")
        for row in db.execute("""
            SELECT id, slice_id, ai_name, channel, used_at, status FROM usage_ledger
            ORDER BY id DESC LIMIT 10
        """):
            print(f"  • #{row['id']} ｜ {row['ai_name']} ｜ {row['channel']} ｜ {row['status']} ｜ {row['used_at']}")
            print(f"    对应切片 {row['slice_id']}")


def fixture(path):
    initialize(path)
    recording = dict(id="demo-recording", filename="虚构测试录音.wav", recorded_at="2026-11-29 09:30",
                     duration_sec=60.1, summary="模拟设备校准议题。", full_transcript="本地完整文字。")
    rows = []
    for id_, category, importance, sharing, text in (
        ("demo-public", "已匹配任务", "高", 1, "下次会议核对设备校准结果。"),
        ("demo-idea", "高价值待建档", "中", 1, "准备研究校准流程。"),
        ("demo-chitchat", "无效闲聊", "低", 0, "临时闲聊。"),
        ("demo-private", "隐私隔离", "低", 0, "本地隔离文字。"),
    ):
        rows.append(dict(id=id_, recording_id=recording["id"], title="模拟片段", summary=text,
                         content=text, category=category, topic_tag="#校准", importance=importance,
                         start_time="00:00:10.125", end_time="00:00:21.500", in_mcp=sharing))
    save_recording(path, recording, rows)
    (path.parent / "本地隐私拦截词.txt").write_text("密码\n", encoding="utf-8")


async def exercise(path):
    parameters = StdioServerParameters(
        command=sys.executable, args=["-B", str(ROOT / "mcp_server.py"), "--db", str(path)],
    )
    async with stdio_client(parameters) as (receive, send), ClientSession(receive, send) as session:
        await session.initialize()
        assert {tool.name for tool in (await session.list_tools()).tools} == TOOLS
        unused = await session.call_tool("list_unused_important_slices")
        assert [item["slice_id"] for item in unused.structuredContent["slices"]] == ["demo-public", "demo-idea"]
        result = await session.call_tool("get_mcp_slices", {"slice_id": "demo-public", "keyword": "校准"})
        item, = result.structuredContent["slices"]
        assert item["recording_filename"] == "虚构测试录音.wav" and item["start_time"] == "00:00:10.125"
        assert "confirm_slice_absorbed" in result.structuredContent["receipt_hint"]
        for hidden in ("demo-private", "demo-chitchat"):
            result = await session.call_tool("get_mcp_slices", {"slice_id": hidden})
            assert result.structuredContent["slices"] == []

        args = {"slice_id": "demo-public", "ai_name": "Codex 自测", "absorption_summary": "好的收到"}
        rejected = await session.call_tool("confirm_slice_absorbed", args)
        assert rejected.isError
        with database(path, readonly=True) as db:
            assert db.execute("SELECT COUNT(*) FROM usage_ledger").fetchone()[0] == 0
        print("  ✓ 「好的收到」已拦截，未产生账目")

        args["absorption_summary"] = "根据切片把设备校准结果核对加入了下次会议议程。"
        denied = await session.call_tool("confirm_slice_absorbed", dict(args, slice_id="demo-private"))
        assert denied.isError
        accepted = await session.call_tool("confirm_slice_absorbed", args)
        assert not accepted.isError and accepted.structuredContent["ok"]
        same = await session.call_tool("confirm_slice_absorbed", args)
        assert accepted.structuredContent["ledger_id"] == same.structuredContent["ledger_id"]
        unused = await session.call_tool("list_unused_important_slices")
        assert [row["slice_id"] for row in unused.structuredContent["slices"]] == ["demo-idea"]
        with database(path, readonly=True) as db:
            row, = db.execute("SELECT channel, status FROM usage_ledger")
            assert tuple(row) == ("MCP自动", "已核验吸收")
        print("  ✓ 正常回执已入账，切片已从未使用清单移出")
        print("  ✓ 隐私和闲聊不可查询，重复回执只记一笔")


def main():
    try:
        overview(ROOT / DB_NAME)
        print("\nMCP 自测（使用临时样本，不会改动你的总账）")
        with TemporaryDirectory(prefix="ring-hub-selftest-") as folder:
            path = Path(folder) / DB_NAME
            fixture(path)
            asyncio.run(exercise(path))
    except (OSError, sqlite3.Error, AssertionError, ExceptionGroup) as error:
        print(f"自测未通过（{type(error).__name__}）。")
        return 1
    print("\n全部检查通过。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
