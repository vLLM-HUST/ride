"""Render the gate decisions and original receipts as a single portable file."""
import base64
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
    for filename, caption in (("audit-a.json", "首次部署"), ("audit-final-service.json", "回滚后保留运行")):
        if (folder / filename).exists():
            audit = json.loads((folder / filename).read_text())
            physical += f"<h2>{caption}的四个物理副本</h2>" + table(
                ["主机", "副本 / Actor", "GPU UUID", "完成请求"], [
                    (r["host"], r["replica_id"] + " / " + r["actor_id"], r["gpu_uuid"], len(r["request_ids"]))
                    for r in audit["replicas"]])
    archive = folder / "operations.tar.gz"
    archive_link = ""
    if archive.exists():
        encoded = base64.b64encode(archive.read_bytes()).decode("ascii")
        archive_link = f'<p><a download="operations.tar.gz" href="data:application/gzip;base64,{encoded}">下载 Head 上各阶段的原始命令与日志</a></p>'
    notes = "".join(f"<li>{escape(note)}</li>" for note in data.get("operational_notes", []))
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
<h2>运行边界与实测异常</h2><ul>{notes}</ul><h2>命令与原始回执</h2>{archive_link}{"".join(receipts)}</html>""")


if __name__ == "__main__":
    render(Path(sys.argv[1]), Path(sys.argv[2]))
