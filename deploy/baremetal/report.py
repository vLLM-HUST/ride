"""Render the gate decisions and original receipts as a single portable file."""
import json
import sys
from html import escape
from pathlib import Path


def table(headers, records):
    head = "".join(f"<th>{escape(x)}</th>" for x in headers)
    rows = ["".join(f"<td>{escape(str(x))}</td>" for x in row) for row in records]
    return f"<table><thead><tr>{head}</tr></thead><tbody>" + "".join(f"<tr>{r}</tr>" for r in rows) + "</tbody></table>"


def render(folder, output):
    data = json.loads((folder / "summary.json").read_text())
    gates = table(["验收项", "判定", "证据与边界"], [(name, item["status"], item["reason"]) for name, item in data["decisions"].items()])
    physical = ""
    if (folder / "audit-a.json").exists():
        audit = json.loads((folder / "audit-a.json").read_text())
        physical = "<h2>首次部署的四个物理副本</h2>" + table(
            ["主机", "副本 / Actor", "GPU UUID", "完成请求"], [
                (r["host"], r["replica_id"] + " / " + r["actor_id"], r["gpu_uuid"], len(r["request_ids"]))
                for r in audit["replicas"]])
    receipts = []
    for filename in data["receipts"]:
        raw = (folder / filename).read_text(errors="replace")
        receipts.append(f"<details><summary>{escape(filename)}</summary><pre>{escape(raw)}</pre></details>")
    output.write_text(f"""<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>RIDE 四机 A6000 验收</title><style>
body{{font:16px/1.65 system-ui,sans-serif;max-width:1120px;margin:3rem auto;padding:0 1rem;color:#182d40}}
table{{border-collapse:collapse;width:100%}} th,td{{text-align:left;vertical-align:top;padding:.6rem;border-bottom:1px solid #cadae4;overflow-wrap:anywhere}}
h2{{margin-top:2rem}}pre{{white-space:pre-wrap;overflow-wrap:anywhere;background:#f0f5f7;padding:1rem}}summary{{cursor:pointer}}
</style><h1>RIDE 四机 A6000 裸金属部署验收</h1><p>{escape(data["conclusion"])}</p>
<h2>运行架构</h2><p>{escape(data["architecture"])}</p>
<h2>六项判定</h2>{gates}{physical}<h2>服务入口</h2><p>{escape(data["endpoints"])}</p>
<h2>命令与原始回执</h2>{"".join(receipts)}</html>""")


if __name__ == "__main__":
    render(Path(sys.argv[1]), Path(sys.argv[2]))
