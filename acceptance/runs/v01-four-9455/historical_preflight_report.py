"""Refresh the live addendum from returned models, GPU UUIDs and request records."""
import html,json,re,subprocess
from pathlib import Path
d=Path(__file__).resolve().parent
a=d.parents[1]
def line(name,tag):
    return json.loads(next(s.split(tag,1)[1] for s in (d/name).read_text().splitlines() if tag in s and 'Running entrypoint' not in s))
def dump(path,value):path.write_text(json.dumps(value,ensure_ascii=False,indent=2)+"\n")
nodes=line("ride-v01-gpu-ids.log","INVENTORY ")
hosts={}
for f in d.glob("campus-*-device.txt"):
    rows=f.read_text().splitlines()
    if len(rows)==2:hosts[rows[1].split(",")[0]]=rows[0]
devices=[dict(pod=n["pod"],ip=n["ip"],host=hosts[n["gpu"].split(",")[0]],gpu=n["gpu"]) for n in nodes if n["gpu"]]
chat=line("ride-v01-first.log","REAL_CHAT ")
assert chat["choices"][0]["finish_reason"]=="stop" and chat["usage"]["completion_tokens"]>0
dump(d/"first-chat.json",chat)
s=json.loads((a/"summary.json").read_text())
if "previous_workspace_check" not in s:s["previous_workspace_check"]=s["latest_workspace_check"]
s["latest_workspace_check"]=dict(workspace="admin/myc-ride-v01-four",platform_ray="2.56.1",isolated_ray="2.60.0",hardware=devices,evidence="runs/v01-four-9455/ride-v01-gpu-ids.log")
s["resources_reserved_by_run"]=devices
s["current_gpu_requests"]=1
s["functional_gates"]["G0"].update(reason="工作区已建，GPU UUID 与模型文件已核对。模板第四卡实际为 jm，预期 tm3；镜像摘要与正式生命周期入口待核验。",evidence="runs/v01-four-9455/ride-v01-gpu-ids.log")
s["functional_gates"]["G1"].update(reason="tm1 的 2.60.0 原生 LLMServer 已收到实际回复。四副本分布、取消与双模型联合验收另计。",evidence="runs/v01-four-9455/first-chat.json")
s["limitations"][0]="指定 tm1–tm4，工作区实际持有 tm1、tm2、tm4、jm。"
s["calibration_results"]={}
for p in sorted(d.glob("calibration-*/**/programs.jsonl")):
    rows=[json.loads(l) for l in p.read_text().splitlines()]
    s["calibration_results"][str(p.relative_to(d))]=dict(arrivals=len(rows),completed=sum(x['outcome']=='completed' for x in rows))
for p in sorted(d.glob("dual-*/chat.json")):
    r=json.loads(p.read_text())
    s.setdefault("dual_model_observations",{})[str(p.relative_to(d))]={"status":r["status"],"http":[o.get("http_status") for o in r["observations"]]}
dump(d/"preflight-summary.json",s)
base=subprocess.check_output(["git","show","064c7a2:acceptance/report.html"],cwd=a,text=True)
link=lambda p,label:'<a href="runs/v01-four-9455/'+p+'">'+html.escape(label)+'</a>'
entries=[link("first-chat.json","HTTP 回复和 token 用量"),link("ride-v01-first.log","Serve 与 vLLM 原始日志"),link("ride-v01-gpu-ids.log","工作区 GPU UUID"),link("ride-v01-models.log","两套权重配置与大小"),link("calibration-adjustment.json","校准参数调整")]
for p in sorted(d.glob("dual-*/chat.json"))+sorted(d.glob("calibration-*/**/programs.jsonl")):
    entries.append(link(str(p.relative_to(d)),str(p.relative_to(d))))
cut=base.index("</h1>")+5
section='<h2>9455 专属工作区实测</h2><p>平台 Ray 2.56.1，隔离推理 Ray 2.60.0。在 tm1 的 A6000 上，Qwen2.5-0.5B 收到 35 个输入 token 并生成 9 个 token。工作区四张物理卡为 tm1、tm2、tm4、jm。</p><p>'+' · '.join(entries)+'</p><p>正式性能对照尚无结果。当前门槛状态和所有校准观测见 <a href="summary.json">summary.json</a>。</p><details><summary>部署前的预检记录（历史快照）</summary>'
(d/"preflight-report.html").write_text((base[:cut]+section+base[cut:]).replace('</main>','</details></main>'))
